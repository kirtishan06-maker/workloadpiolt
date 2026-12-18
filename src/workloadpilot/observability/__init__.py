"""Structured logging, secret redaction, Kubernetes Events, and Prometheus metrics."""

from workloadpilot.observability.events import (
    DEFAULT_REPORTING_COMPONENT,
    MAX_EVENT_MESSAGE_LENGTH,
    MAX_EVENT_REASON_LENGTH,
    EventRecorder,
    EventSink,
    KubernetesEventRecord,
    build_event_record,
)
from workloadpilot.observability.logging import (
    REDACTED_VALUE,
    ConsoleLogFormatter,
    JsonLogFormatter,
    configure_logging,
    get_log_context,
    get_logger,
    is_sensitive_key,
    log_context,
    redact_value,
    sanitize_message,
)
from workloadpilot.observability.metrics import (
    MetricsServerHandle,
    OperatorMetrics,
    start_metrics_server,
)

__all__ = [
    "DEFAULT_REPORTING_COMPONENT",
    "MAX_EVENT_MESSAGE_LENGTH",
    "MAX_EVENT_REASON_LENGTH",
    "REDACTED_VALUE",
    "ConsoleLogFormatter",
    "EventRecorder",
    "EventSink",
    "JsonLogFormatter",
    "KubernetesEventRecord",
    "MetricsServerHandle",
    "OperatorMetrics",
    "build_event_record",
    "configure_logging",
    "get_log_context",
    "get_logger",
    "is_sensitive_key",
    "log_context",
    "redact_value",
    "sanitize_message",
    "start_metrics_server",
]
