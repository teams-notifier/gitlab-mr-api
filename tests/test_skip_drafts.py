#!/usr/bin/env python3
"""Tests for skip_drafts (query param or X-Skip-Drafts header): drafts are never posted, ready MRs are."""

import uuid

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from webhook.messaging import MRMessRef


async def _posts_for(payload, mock_database, skip_drafts: bool) -> int:
    conv_token = uuid.UUID("11111111-1111-1111-1111-111111111111")
    msg_ref = MRMessRef(merge_request_message_ref_id=1, conversation_token=conv_token, message_id=None)

    mri = MagicMock()
    mri.merge_request_ref_id = 1
    mri.merge_request_payload = payload
    mri.merge_request_extra_state.opener = payload.user
    mri.merge_request_extra_state.approvers = {}
    mri.merge_request_extra_state.discussion_stats = None
    mock_database.connection.fetchrow.return_value = {
        "merge_request_message_ref_id": 1,
        "merge_request_extra_state": mri.merge_request_extra_state,
        "message_id": None,
        "last_processed_updated_at": None,
    }

    with (
        patch("webhook.merge_request.database", mock_database),
        patch("webhook.messaging.database", mock_database),
        patch("webhook.merge_request.dbh.get_or_create_merge_request_ref_id", return_value=1),
        patch("webhook.merge_request.dbh.update_merge_request_ref_payload", return_value=mri),
        patch("webhook.merge_request.dbh.get_merge_request_ref_infos", return_value=mri),
        patch("webhook.merge_request.render", return_value={"type": "AdaptiveCard"}),
        patch("webhook.merge_request.get_or_create_message_refs", return_value={str(conv_token): msg_ref}),
        patch("webhook.merge_request.get_all_message_refs", return_value=[msg_ref]),
        patch("httpx.AsyncClient") as mock_client_class,
    ):
        mock_client = AsyncMock()
        mock_response = MagicMock(status_code=200)
        mock_response.json.return_value = {"message_id": str(uuid.uuid4())}
        mock_client.request = AsyncMock(return_value=mock_response)
        mock_client_class.return_value.__aenter__.return_value = mock_client

        from webhook.merge_request import merge_request

        await merge_request(
            mr=payload,
            conversation_tokens=[str(conv_token)],
            participant_ids_filter=[],
            new_commits_revoke_approvals=False,
            skip_drafts=skip_drafts,
        )

    return sum(1 for c in mock_client.request.call_args_list if c[0][0] == "POST")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("action", "draft", "wip", "skip_drafts", "posted"),
    [
        ("open", True, False, True, False),
        ("reopen", True, False, True, False),
        ("open", False, True, True, False),
        ("open", True, False, False, True),
        ("open", False, False, True, True),
        ("update", False, False, True, True),
    ],
    ids=[
        "draft-open-skipped",
        "draft-reopen-skipped",
        "wip-open-skipped",
        "draft-open-posted-without-param",
        "ready-open-posted",
        "ready-update-posted",
    ],
)
async def test_skip_drafts(
    sample_merge_request_payload, mock_database, action, draft, wip, skip_drafts, posted
):
    payload = sample_merge_request_payload
    payload.object_attributes.action = action
    payload.object_attributes.state = "opened"
    payload.object_attributes.draft = draft
    payload.object_attributes.work_in_progress = wip
    payload.changes = {}

    assert (await _posts_for(payload, mock_database, skip_drafts) > 0) is posted


async def _post_webhook(payload, query: str, headers: dict[str, str]):
    import httpx

    from app import app
    from app import config

    with (
        patch.object(config, "is_valid_token", return_value=True),
        patch("webhook.merge_request", new=AsyncMock()) as mock_mr,
    ):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            res = await client.post(
                f"/api/v1/gitlab-webhook{query}",
                json=payload.model_dump(mode="json"),
                headers={
                    "X-Gitlab-Token": "t",
                    "X-Conversation-Token": "11111111-1111-1111-1111-111111111111",
                    **headers,
                },
            )
    return res, mock_mr


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("query", "headers", "expected"),
    [
        ("", {}, False),
        ("?skip_drafts=true", {}, True),
        ("", {"X-Skip-Drafts": "true"}, True),
        ("?skip_drafts=false", {"X-Skip-Drafts": "true"}, True),
        ("?skip_drafts=true", {"X-Skip-Drafts": "false"}, True),
        ("", {"X-Skip-Drafts": "false"}, False),
    ],
    ids=[
        "none",
        "query",
        "header",
        "header-wins-over-false-query",
        "query-wins-over-false-header",
        "header-false",
    ],
)
async def test_endpoint_forwards_skip_drafts(sample_merge_request_payload, query, headers, expected):
    res, mock_mr = await _post_webhook(sample_merge_request_payload, query, headers)

    assert res.status_code == 200, res.text
    mock_mr.assert_awaited_once()
    assert mock_mr.call_args.kwargs["skip_drafts"] is expected


@pytest.mark.asyncio
async def test_endpoint_rejects_invalid_skip_drafts_header(sample_merge_request_payload):
    res, mock_mr = await _post_webhook(sample_merge_request_payload, "", {"X-Skip-Drafts": "maybe"})

    assert res.status_code == 422
    mock_mr.assert_not_awaited()
