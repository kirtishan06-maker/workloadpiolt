"""Unit tests for structured logging, context binding, and secret redaction."""

import io
import json

import pytest

from workloadpilot.config import LogFormat, LogLevel
from workloadpilot.observability.logging import (
    REDACTED_VALUE,
    configure_logging,
    get_log_context,
    get_logger,
    log_context,
)


@pytest.mark.unit
def test_json_logging_includes_context_and_extra_fields() -> None:
    stream = io.StringIO()
    configure_logging(level=LogLevel.INFO, log_format=LogFormat.JSON, stream=stream)
    logger = get_logger("reconciler")

    with log_context(workflow_name="etl-daily", namespace="default", attempt=1):
        logger.info("Scheduled stage job", extra={"stage": "extract", "duration_ms": 12})

    assert get_log_context() == {}

    output = stream.getvalue().strip()
    record = json.loads(output)
    assert record["level"] == "INFO"
    assert record["logger"] == "workloadpilot.reconciler"
    assert record["message"] == "Scheduled stage job"
    assert record["fields"] == {
        "workflow_name": "etl-daily",
        "namespace": "default",
        "attempt": 1,
        "stage": "extract",
        "duration_ms": 12,
    }


@pytest.mark.unit
def test_logging_redacts_sensitive_fields_and_bearer_tokens() -> None:
    stream = io.StringIO()
    configure_logging(level=LogLevel.INFO, log_format=LogFormat.JSON, stream=stream)
    logger = get_logger("api")

    with log_context(api_token="super-secret-token", workflow_name="wf-1"):
        logger.warning(
            "Rejected request with Bearer abc123.def456.ghi789",
            extra={
                "nested": {
                    "password": "my-db-password",
                    "kubeconfig": "secret-kubeconfig-yaml",
                    "safe_key": "visible",
                }
            },
        )

    record = json.loads(stream.getvalue().strip())
    assert f"Bearer {REDACTED_VALUE}" in record["message"]
    assert "abc123.def456.ghi789" not in record["message"]
    assert record["fields"]["api_token"] == REDACTED_VALUE
    assert record["fields"]["workflow_name"] == "wf-1"
    assert record["fields"]["nested"]["password"] == REDACTED_VALUE
    assert record["fields"]["nested"]["kubeconfig"] == REDACTED_VALUE
    assert record["fields"]["nested"]["safe_key"] == "visible"


@pytest.mark.unit
def test_console_logging_format_and_exception_rendering() -> None:
    stream = io.StringIO()
    configure_logging(level=LogLevel.DEBUG, log_format=LogFormat.CONSOLE, stream=stream)
    logger = get_logger("workloadpilot.operator")

    try:
        raise RuntimeError("boom")
    except RuntimeError:
        logger.exception("Unhandled error", extra={"stage": "load"})

    output = stream.getvalue()
    assert "ERROR" in output
    assert "workloadpilot.operator - Unhandled error" in output
    assert "stage='load'" in output
    assert "RuntimeError: boom" in output


@pytest.mark.unit
def test_configure_logging_replaces_handlers_and_rejects_invalid_level() -> None:
    stream = io.StringIO()
    logger = configure_logging(level="INFO", log_format="json", stream=stream)
    configure_logging(level="DEBUG", log_format="console", stream=stream)
    assert len(logger.handlers) == 1

    with pytest.raises(ValueError, match="Unsupported log level"):
        configure_logging(level="VERBOSE", log_format="json", stream=stream)


@pytest.mark.unit
def test_logging_redacts_lists_tuples_and_renders_json_exceptions() -> None:
    stream = io.StringIO()
    configure_logging(level=LogLevel.INFO, log_format=LogFormat.JSON, stream=stream)
    logger = get_logger("worker")

    try:
        raise ValueError("bad input")
    except ValueError:
        logger.exception(
            "Failed stage",
            extra={
                "items": [{"token": "secret-1"}, "Bearer xyz987"],
                "pair": ("ok", {"password": "pw"}),
            },
        )

    record = json.loads(stream.getvalue().strip())
    assert record["fields"]["items"] == [{"token": REDACTED_VALUE}, f"Bearer {REDACTED_VALUE}"]
    assert record["fields"]["pair"] == ["ok", {"password": REDACTED_VALUE}]
    assert "ValueError: bad input" in record["exception"]


@pytest.mark.unit
def test_console_logging_without_fields() -> None:
    stream = io.StringIO()
    configure_logging(level=LogLevel.INFO, log_format=LogFormat.CONSOLE, stream=stream)
    logger = get_logger("startup")
    logger.info("Operator initialized")
    output = stream.getvalue().strip()
    assert "workloadpilot.startup - Operator initialized" in output
    assert output.endswith("Operator initialized")
