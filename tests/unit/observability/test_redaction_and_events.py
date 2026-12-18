"""Unit tests for M09 enhanced secret redaction and sanitized Kubernetes Event recording."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from workloadpilot.observability import (
    MAX_EVENT_MESSAGE_LENGTH,
    MAX_EVENT_REASON_LENGTH,
    REDACTED_VALUE,
    EventRecorder,
    KubernetesEventRecord,
    OperatorMetrics,
    build_event_record,
    sanitize_message,
)


class _RecordingSink:
    def __init__(self) -> None:
        self.records: list[tuple[Mapping[str, Any], KubernetesEventRecord]] = []

    def emit(self, body: Mapping[str, Any], event: KubernetesEventRecord) -> None:
        self.records.append((body, event))


def test_sanitize_message_redacts_multiple_secret_formats() -> None:
    assert "tok123" not in sanitize_message("Authorization: Bearer tok123")
    assert "dXNlcjpwYXNz" not in sanitize_message("Authorization: Basic dXNlcjpwYXNz")
    assert "s3cr3t" not in sanitize_message("connect failed password=s3cr3t&mode=fast")
    assert "mykey" not in sanitize_message("api_key: 'mykey'")
    assert "dbpass" not in sanitize_message("postgres://admin:dbpass@db.internal:5432/app")
    assert "AKIA1234567890ABCDEF" not in sanitize_message("key=AKIA1234567890ABCDEF")
    pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAK\n-----END RSA PRIVATE KEY-----"
    assert sanitize_message(pem) == REDACTED_VALUE


def test_event_record_sanitizes_and_truncates_fields() -> None:
    body = {
        "apiVersion": "workflows.workloadpilot.dev/v1alpha1",
        "kind": "BatchWorkflow",
        "metadata": {"name": "wf-1", "namespace": "team-a", "uid": "uid-1"},
    }
    ts = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
    rec = build_event_record(
        body,
        event_type="Warning",
        reason="R" * 200,
        message="token=topsecret " + ("m" * 1200),
        timestamp=ts,
    )
    assert len(rec.reason) == MAX_EVENT_REASON_LENGTH
    assert rec.reason.endswith("...")
    assert len(rec.message) == MAX_EVENT_MESSAGE_LENGTH
    assert rec.message.endswith("...")
    assert "topsecret" not in rec.message
    assert rec.involved_object == {
        "apiVersion": "workflows.workloadpilot.dev/v1alpha1",
        "kind": "BatchWorkflow",
        "name": "wf-1",
        "namespace": "team-a",
        "uid": "uid-1",
    }
    assert rec.timestamp == ts


def test_event_recorder_emits_and_increments_metrics() -> None:
    sink = _RecordingSink()
    metrics = OperatorMetrics()
    recorder = EventRecorder(sink, reporting_instance="op-pod-1", metrics=metrics)
    body = {
        "apiVersion": "workflows.workloadpilot.dev/v1alpha1",
        "kind": "BatchWorkflow",
        "metadata": {"name": "wf-2", "namespace": "default"},
    }
    recorder.emit(
        body,
        event_type="Normal",
        reason="JobScheduled",
        message="Scheduled job with password=secretval",
    )
    assert len(sink.records) == 1
    assert "secretval" not in sink.records[0][1].message
    rendered = metrics.render_prometheus().decode("utf-8")
    assert 'workloadpilot_events_emitted_total{reason="JobScheduled",type="Normal"} 1.0' in rendered
