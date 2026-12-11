#!/bin/bash

if [ -n "$OTEL_EXPORTER_OTLP_ENDPOINT" ]; then
    export OTEL_PYTHON_EXCLUDED_URLS=${OTEL_PYTHON_EXCLUDED_URLS:-healthz}
    # Logs stay on stdout as JSON; the OTLP log handler chokes on structlog's _logger record attribute.
    export OTEL_LOGS_EXPORTER=${OTEL_LOGS_EXPORTER:-none}
    exec /app/.venv/bin/opentelemetry-instrument \
        --traces_exporter otlp \
        --metrics_exporter otlp \
        --service_name notifier-gitlab-mr-api \
        /app/.venv/bin/uvicorn app:app --host 0.0.0.0 --port 8000
else
    exec /app/.venv/bin/uvicorn app:app --host 0.0.0.0 --port 8000
fi
