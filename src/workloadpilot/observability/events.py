"""Secret-safe Kubernetes Event formatting and recording utilities."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict

from workloadpilot.observability.logging import sanitize_message
from workloadpilot.observability.metrics import OperatorMetrics

MAX_EVENT_REASON_LENGTH = 128
MAX_EVENT_MESSAGE_LENGTH = 1024
DEFAULT_REPORTING_COMPONENT = "workloadpilot-operator"


def _truncate(text: str, max_length: int) -> str:
    if len(text) <= max_length:
        return text
    if max_length <= 3:
        return text[:max_length]
    return f"{text[: max_length - 3]}..."


class KubernetesEventRecord(BaseModel):
    """Sanitized, Kubernetes-compatible Event payload."""

    model_config = ConfigDict(frozen=True)

    type: Literal["Normal", "Warning"]
    reason: str
    message: str
    involved_object: dict[str, Any]
    reporting_component: str = DEFAULT_REPORTING_COMPONENT
    reporting_instance: str = DEFAULT_REPORTING_COMPONENT
    timestamp: datetime


@runtime_checkable
class EventSink(Protocol):
    """Abstract destination for emitted Kubernetes Events."""

    def emit(self, body: Mapping[str, Any], event: KubernetesEventRecord) -> None: ...


def build_event_record(
    body: Mapping[str, Any],
    *,
    event_type: Literal["Normal", "Warning"],
    reason: str,
    message: str,
    reporting_component: str = DEFAULT_REPORTING_COMPONENT,
    reporting_instance: str | None = None,
    timestamp: datetime | None = None,
) -> KubernetesEventRecord:
    """Create a secret-sanitized, length-bounded KubernetesEventRecord."""
    raw_metadata = body.get("metadata")
    metadata: Mapping[str, Any] = raw_metadata if isinstance(raw_metadata, Mapping) else {}

    involved_object: dict[str, Any] = {
        "apiVersion": str(body.get("apiVersion") or ""),
        "kind": str(body.get("kind") or ""),
        "name": str(metadata.get("name") or "unknown"),
        "namespace": str(metadata.get("namespace") or "default"),
    }
    if metadata.get("uid"):
        involved_object["uid"] = str(metadata["uid"])

    clean_reason = _truncate(
        sanitize_message(reason.strip() or "Reconciled"),
        MAX_EVENT_REASON_LENGTH,
    )
    clean_message = _truncate(
        sanitize_message(message.strip()),
        MAX_EVENT_MESSAGE_LENGTH,
    )
    instance = (reporting_instance or reporting_component).strip() or reporting_component

    return KubernetesEventRecord(
        type=event_type,
        reason=clean_reason,
        message=clean_message,
        involved_object=involved_object,
        reporting_component=reporting_component,
        reporting_instance=instance,
        timestamp=timestamp if timestamp is not None else datetime.now(UTC),
    )


class EventRecorder:
    """Records sanitized Kubernetes Events via an EventSink and optional OperatorMetrics."""

    def __init__(
        self,
        sink: EventSink,
        *,
        reporting_component: str = DEFAULT_REPORTING_COMPONENT,
        reporting_instance: str | None = None,
        metrics: OperatorMetrics | None = None,
    ) -> None:
        self._sink = sink
        self._reporting_component = reporting_component
        self._reporting_instance = reporting_instance or reporting_component
        self._metrics = metrics

    def emit(
        self,
        body: Mapping[str, Any],
        *,
        event_type: Literal["Normal", "Warning"],
        reason: str,
        message: str,
        timestamp: datetime | None = None,
    ) -> KubernetesEventRecord:
        """Sanitize, record, and emit a single Kubernetes Event."""
        record = build_event_record(
            body,
            event_type=event_type,
            reason=reason,
            message=message,
            reporting_component=self._reporting_component,
            reporting_instance=self._reporting_instance,
            timestamp=timestamp,
        )
        self._sink.emit(body, record)
        if self._metrics is not None:
            self._metrics.record_event_emitted(
                event_type=record.type,
                reason=record.reason,
            )
        return record


__all__ = [
    "DEFAULT_REPORTING_COMPONENT",
    "MAX_EVENT_MESSAGE_LENGTH",
    "MAX_EVENT_REASON_LENGTH",
    "EventRecorder",
    "EventSink",
    "KubernetesEventRecord",
    "build_event_record",
]
