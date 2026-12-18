"""Unit tests for M09 Prometheus metrics collectors and HTTP metrics server."""

from __future__ import annotations

from urllib.request import urlopen

from workloadpilot.observability import OperatorMetrics, start_metrics_server


def test_metrics_record_security_events_and_reconcile_duration() -> None:
    metrics = OperatorMetrics()
    metrics.record_security_rejection(code="PLAINTEXT_SECRET_ENV")
    metrics.record_event_emitted(event_type="Warning", reason="SecurityRejected")
    metrics.observe_reconcile_duration(trigger="create", outcome="success", seconds=0.042)

    rendered = metrics.render_prometheus().decode("utf-8")
    assert "workloadpilot_security_rejections_total" in rendered
    assert 'code="PLAINTEXT_SECRET_ENV"' in rendered
    assert "workloadpilot_events_emitted_total" in rendered
    assert "workloadpilot_reconcile_duration_seconds_bucket" in rendered


def test_start_and_stop_metrics_server_serves_prometheus_endpoint() -> None:
    metrics = OperatorMetrics()
    metrics.record_reconcile(trigger="timer", outcome="success")
    handle = start_metrics_server(metrics, host="127.0.0.1", port=0)
    try:
        with urlopen(f"http://127.0.0.1:{handle.port}/metrics", timeout=5) as resp:
            assert resp.status == 200
            body = resp.read().decode("utf-8")
        assert "workloadpilot_reconcile_total" in body
    finally:
        handle.stop()
