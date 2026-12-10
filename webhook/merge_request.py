#!/usr/bin/env python3
import asyncio
import contextlib
import datetime
import hashlib

from collections.abc import AsyncIterator

import asyncpg
import fastapi_structured_logging
import httpx

import periodic_cleanup

from cards.render import render
from config import config
from db import compute_mri_fingerprint
from db import database
from db import dbh
from db import has_unresolved_threads
from db import make_mr_summary
from gitlab_api import fetch_and_persist_discussion_stats
from gitlab_model import MergeRequestPayload
from webhook.messaging import create_or_update_message
from webhook.messaging import drop_messages
from webhook.messaging import get_all_message_refs
from webhook.messaging import get_or_create_message_refs
from webhook.messaging import update_all_messages_transactional
from webhook.messaging import update_message_with_fingerprint


logger = fastapi_structured_logging.get_logger()


@contextlib.asynccontextmanager
async def mr_lock(
    merge_request_ref_id: int, *, timeout: float = 30.0, poll: float = 0.05
) -> AsyncIterator[None]:
    """Serialise the handlers of one merge request across both replicas.

    Transaction-scoped: the pool never resets sessions (NoResetConnection), so a session lock
    would leak. Polled: a waiter must not pin a pool connection while it waits.
    """
    deadline = asyncio.get_running_loop().time() + timeout
    async with database.handler_slots:
        while True:
            connection: asyncpg.Connection
            async with await database.acquire() as connection:
                async with connection.transaction():
                    acquired = await connection.fetchval(
                        "SELECT pg_try_advisory_xact_lock(1, $1::int)", merge_request_ref_id
                    )
                    if acquired:
                        yield
                        return
            if asyncio.get_running_loop().time() >= deadline:
                # Losing the update is worse than a rare concurrent patch: run unlocked.
                logger.warning(
                    "merge request lock not acquired, proceeding unlocked",
                    merge_request_ref_id=merge_request_ref_id,
                    timeout_seconds=timeout,
                )
                yield
                return
            await asyncio.sleep(poll)


class PartialMessageUpdateError(Exception):
    """Raised when some but not all messages were updated successfully."""

    def __init__(self, total: int, failed: int, message: str = ""):
        self.total = total
        self.failed = failed
        self.succeeded = total - failed
        super().__init__(message or f"{failed}/{total} message updates failed")


async def merge_request(
    mr: MergeRequestPayload,
    conversation_tokens: list[str],
    participant_ids_filter: list[int],
    new_commits_revoke_approvals: bool,
    skip_drafts: bool = False,
):
    payload_fingerprint = hashlib.sha256(mr.model_dump_json().encode("utf8")).hexdigest()
    payload_updated_at = datetime.datetime.fromisoformat(
        mr.object_attributes.updated_at.replace(" UTC", "+00:00")
    )
    logger.info(
        "processing merge_request hook",
        project_id=mr.object_attributes.target_project_id,
        merge_request_iid=mr.object_attributes.iid,
        object_kind=mr.object_kind,
        fingerprint=payload_fingerprint,
        updated_at=payload_updated_at.isoformat(),
    )

    is_closing_action = mr.object_attributes.action in ("merge", "close") or mr.object_attributes.state in (
        "closed",
        "merged",
    )

    # Phase 1: Get/create MR ref ID WITHOUT updating payload
    # This prevents payload corruption from OOO events
    merge_request_ref_id = await dbh.get_or_create_merge_request_ref_id(mr)

    async with mr_lock(merge_request_ref_id):
        return await _merge_request_locked(
            mr,
            merge_request_ref_id,
            payload_updated_at,
            is_closing_action,
            conversation_tokens,
            participant_ids_filter,
            new_commits_revoke_approvals,
            skip_drafts,
        )


async def _claim_draft_to_ready(
    connection: asyncpg.Connection, merge_request_ref_id: int, payload_updated_at: datetime.datetime
) -> bool:
    # GitLab fans one event out to every hook: only the delivery that claims it reposts. A dedicated
    # marker, because the API refresh also stamps updated_at on the refs. Compare-and-set, so it
    # holds on the unlocked lock-timeout path too; monotonic, so a late older event never re-claims.
    row = await connection.fetchrow(
        """UPDATE merge_request_ref
            SET merge_request_extra_state = jsonb_set(
                merge_request_extra_state, '{draft_to_ready_at}', to_jsonb($1::text)
            )
            WHERE merge_request_ref_id = $2
                AND (
                    merge_request_extra_state->>'draft_to_ready_at' IS NULL
                    OR (merge_request_extra_state->>'draft_to_ready_at')::timestamptz < $1::text::timestamptz
                )
            RETURNING merge_request_ref_id""",
        payload_updated_at.isoformat(),
        merge_request_ref_id,
    )
    return row is not None


async def _merge_request_locked(
    mr: MergeRequestPayload,
    merge_request_ref_id: int,
    payload_updated_at: datetime.datetime,
    is_closing_action: bool,
    conversation_tokens: list[str],
    participant_ids_filter: list[int],
    new_commits_revoke_approvals: bool,
    skip_drafts: bool,
):
    # Early out-of-order check
    # Reopen bypasses OOO: recreates messages after close, or updates existing if close arrives late
    # Closing actions check OOO: late close must not delete a reopened MR's messages
    is_reopen_action = mr.object_attributes.action == "reopen"
    if not is_reopen_action:
        async with await database.acquire() as connection:
            row = await connection.fetchrow(
                """SELECT MAX(last_processed_updated_at) as max_updated_at
                   FROM merge_request_message_ref
                   WHERE merge_request_ref_id = $1""",
                merge_request_ref_id,
            )
            if row and row.get("max_updated_at") is not None:
                if payload_updated_at < row["max_updated_at"]:
                    logger.warning(
                        "skipping entire out of order event",
                        merge_request_ref_id=merge_request_ref_id,
                        payload_updated_at=payload_updated_at.isoformat(),
                        stored_max_updated_at=row["max_updated_at"].isoformat(),
                    )
                    return
                # Same timestamp implies same fingerprint (fingerprint includes updated_at)
                # so duplicate detection is already handled by fingerprint check later

    # Phase 2: OOO check passed - now safe to update payload
    mri = await dbh.update_merge_request_ref_payload(merge_request_ref_id, mr)

    need_cleanup_reschedule = False

    participant_found = True
    if participant_ids_filter:
        participant_found = False
        participant_found |= mri.merge_request_extra_state.opener.id in participant_ids_filter
        participant_found |= any(
            user.id in participant_ids_filter
            for userlist in (mri.merge_request_payload.assignees, mri.merge_request_payload.reviewers)
            for user in userlist
        )

    if mr.object_attributes.action in ("update"):
        async with await database.acquire() as connection:
            row = await connection.fetchrow(
                """UPDATE merge_request_ref
                    SET
                        head_pipeline_id = $1
                    WHERE merge_request_ref_id = $2
                    RETURNING merge_request_extra_state""",
                mr.object_attributes.head_pipeline_id,
                mri.merge_request_ref_id,
            )
            if row is not None:
                mri.merge_request_extra_state = row["merge_request_extra_state"]

            if new_commits_revoke_approvals and mr.object_attributes.oldrev:
                row = await connection.fetchrow(
                    """UPDATE merge_request_ref
                        SET merge_request_extra_state = jsonb_set(merge_request_extra_state, $1, $2::jsonb)
                        WHERE merge_request_ref_id = $3
                        RETURNING merge_request_extra_state""",
                    ["approvers"],
                    {},
                    mri.merge_request_ref_id,
                )
                if row is not None:
                    mri.merge_request_extra_state = row["merge_request_extra_state"]

            if (
                mr.changes
                and "draft" in mr.changes
                and not mr.object_attributes.draft
                and await _claim_draft_to_ready(connection, mri.merge_request_ref_id, payload_updated_at)
            ):
                temp_mri = await dbh.get_merge_request_ref_infos(mr)
                temp_card = render(temp_mri, collapsed=False, show_collapsible=False)
                temp_fingerprint = compute_mri_fingerprint(temp_mri)
                temp_summary = make_mr_summary(temp_mri)

                await update_all_messages_transactional(
                    temp_mri,
                    temp_card,
                    temp_summary,
                    temp_fingerprint,
                    payload_updated_at,
                    "draft-to-ready",
                    schedule_deletion=True,
                    deletion_delay=datetime.timedelta(seconds=0),
                )
                need_cleanup_reschedule = True

    if mr.object_attributes.action in ("approved", "unapproved"):
        v = mr.user.model_dump()
        v["status"] = mr.object_attributes.action

        async with await database.acquire() as connection:
            await connection.fetchrow(
                """UPDATE merge_request_ref
                    SET merge_request_extra_state = jsonb_set(merge_request_extra_state, $1, $2::jsonb)
                    WHERE merge_request_ref_id = $3
                    RETURNING merge_request_extra_state""",
                ["approvers", str(v["id"])],
                v,
                mri.merge_request_ref_id,
            )

    mri = await dbh.get_merge_request_ref_infos(mr)
    datasource_fingerprint = compute_mri_fingerprint(mri)

    had_unresolved_threads = has_unresolved_threads(mri.merge_request_extra_state)

    if await dbh.any_message_needs_update(mri.merge_request_ref_id, datasource_fingerprint):
        updated_extra_state = await fetch_and_persist_discussion_stats(
            merge_request_ref_id=mri.merge_request_ref_id,
            project_url=mr.project.web_url,
            project_id=mr.object_attributes.target_project_id,
            mr_iid=mr.object_attributes.iid,
        )
        if updated_extra_state is not None:
            mri.merge_request_extra_state = updated_extra_state
            datasource_fingerprint = compute_mri_fingerprint(mri)

    now_has_unresolved_threads = has_unresolved_threads(mri.merge_request_extra_state)

    if had_unresolved_threads and not now_has_unresolved_threads and not is_closing_action:
        temp_card = render(mri, collapsed=False, show_collapsible=False)
        await update_all_messages_transactional(
            mri,
            temp_card,
            make_mr_summary(mri),
            datasource_fingerprint,
            payload_updated_at,
            "threads-resolved",
            schedule_deletion=True,
            deletion_delay=datetime.timedelta(seconds=0),
        )
        need_cleanup_reschedule = True

    is_draft = mr.object_attributes.draft or mr.object_attributes.work_in_progress
    should_be_collapsed: bool = (
        is_draft or mr.object_attributes.state in ("closed", "merged") or now_has_unresolved_threads
    )
    card = render(mri, collapsed=should_be_collapsed, show_collapsible=should_be_collapsed)
    summary = make_mr_summary(mri)

    if is_closing_action:
        await update_all_messages_transactional(
            mri,
            card,
            summary,
            datasource_fingerprint,
            payload_updated_at,
            "close/merge",
            schedule_deletion=True,
            deletion_delay=datetime.timedelta(seconds=config.MESSAGE_DELETE_DELAY_SECONDS),
        )
        need_cleanup_reschedule = True
    else:
        await get_or_create_message_refs(
            mri.merge_request_ref_id,
            conversation_tokens,
        )

        # skip_drafts conversations never show a draft: any event on a draft MR removes their card,
        # other conversations keep their collapsed card. The ready event reposts it. After the refs
        # exist, so a first draft event stamps them too. Rescheduled here: the end-of-handler
        # reschedule does not cover the drop and is skipped when a PATCH below fails.
        if skip_drafts and is_draft:
            if await drop_messages(
                mri.merge_request_ref_id, conversation_tokens, datasource_fingerprint, payload_updated_at
            ):
                periodic_cleanup.reschedule()

        all_message_refs = await get_all_message_refs(mri.merge_request_ref_id)

        messages_processed = 0
        messages_failed = 0

        timeout = config.activity_api_timeout()
        async with httpx.AsyncClient(timeout=timeout) as client:
            for mrmsgref in all_message_refs:
                if mrmsgref.last_processed_updated_at is not None:
                    if payload_updated_at < mrmsgref.last_processed_updated_at:
                        logger.warning(
                            "skipping out of order event",
                            merge_request_message_ref_id=mrmsgref.merge_request_message_ref_id,
                            payload_updated_at=payload_updated_at.isoformat(),
                            stored_updated_at=mrmsgref.last_processed_updated_at.isoformat(),
                        )
                        continue
                    if (
                        payload_updated_at == mrmsgref.last_processed_updated_at
                        and mrmsgref.last_processed_fingerprint == datasource_fingerprint
                    ):
                        logger.debug(
                            "message ref already processed - same timestamp and fingerprint",
                            merge_request_message_ref_id=mrmsgref.merge_request_message_ref_id,
                            fingerprint=datasource_fingerprint,
                        )
                        continue

                try:
                    if mrmsgref.message_id is None:
                        conv_token_str = str(mrmsgref.conversation_token)
                        if conv_token_str not in conversation_tokens:
                            logger.debug(
                                "message ref has no message_id, conv_token not in webhook - skipping",
                                merge_request_message_ref_id=mrmsgref.merge_request_message_ref_id,
                                conversation_token=conv_token_str,
                            )
                            continue

                        mrmsgref.message_id = await create_or_update_message(
                            client,
                            mrmsgref,
                            card=card,
                            summary=summary,
                            update_only=(
                                (
                                    is_draft
                                    and (skip_drafts or mr.object_attributes.action not in ("open", "reopen"))
                                )
                                or not participant_found
                            ),
                            project_id=mr.object_attributes.target_project_id,
                            mr_iid=mr.object_attributes.iid,
                        )

                        if mrmsgref.message_id is not None:
                            async with await database.acquire() as conn:
                                await conn.execute(
                                    """UPDATE merge_request_message_ref
                                       SET message_id = $1, last_processed_fingerprint = $2,
                                           last_processed_updated_at = $3
                                       WHERE merge_request_message_ref_id = $4
                                         AND (last_processed_updated_at IS NULL
                                              OR last_processed_updated_at < $3)""",
                                    mrmsgref.message_id,
                                    datasource_fingerprint,
                                    payload_updated_at,
                                    mrmsgref.merge_request_message_ref_id,
                                )
                        else:
                            async with await database.acquire() as conn:
                                row = await conn.fetchrow(
                                    """SELECT message_id, last_processed_updated_at
                                       FROM merge_request_message_ref
                                       WHERE merge_request_message_ref_id = $1""",
                                    mrmsgref.merge_request_message_ref_id,
                                )
                                if row and row["message_id"] is not None:
                                    existing_ts = row["last_processed_updated_at"]
                                    if existing_ts is None or payload_updated_at > existing_ts:
                                        mrmsgref.message_id = row["message_id"]
                                        await update_message_with_fingerprint(
                                            client,
                                            mrmsgref,
                                            card,
                                            summary,
                                            datasource_fingerprint,
                                            payload_updated_at,
                                            project_id=mr.object_attributes.target_project_id,
                                            mr_iid=mr.object_attributes.iid,
                                        )
                    else:
                        await update_message_with_fingerprint(
                            client,
                            mrmsgref,
                            card,
                            summary,
                            datasource_fingerprint,
                            payload_updated_at,
                            project_id=mr.object_attributes.target_project_id,
                            mr_iid=mr.object_attributes.iid,
                        )
                    messages_processed += 1
                except Exception:
                    messages_failed += 1
                    logger.error(
                        "failed to process message, continuing to next",
                        merge_request_message_ref_id=mrmsgref.merge_request_message_ref_id,
                        conversation_token=str(mrmsgref.conversation_token),
                        exc_info=True,
                    )

        if messages_failed > 0:
            raise PartialMessageUpdateError(
                total=messages_processed + messages_failed,
                failed=messages_failed,
            )

    if need_cleanup_reschedule:
        periodic_cleanup.reschedule()

    return {
        "merge_request_infos": mri,
    }
