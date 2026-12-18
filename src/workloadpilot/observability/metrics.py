"""Prometheus metrics for WorkloadPilot operator reliability and recovery."""

from __future__ import annotations

from dataclasses import dataclass, field
from threading import Thread
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    make_wsgi_app,
)


@dataclass(slots=True)
class OperatorMetrics:
    """Thread-safe Prometheus metric collectors for reconciliation and recovery."""

    registry: CollectorRegistry = field(default_factory=CollectorRegistry)
    reconcile_total: Counter = field(init=False)
    reconcile_conflicts_total: Counter = field(init=False)
    api_retries_total: Counter = field(init=False)
    jobs_adopted_total: Counter = field(init=False)
    jobs_rejected_total: Counter = field(init=False)
    workflows_queued_total: Counter = field(init=False)
    workflows_admitted_total: Counter = field(init=False)
    stale_state_repairs_total: Counter = field(init=False)
    security_rejections_total: Counter = field(init=False)
    events_emitted_total: Counter = field(init=False)
    reconcile_duration_seconds: Histogram = field(init=False)
    workflows_running: Gauge = field(init=False)
    workflows_queued: Gauge = field(init=False)
    leader_status: Gauge = field(init=False)
    recovery_completed: Gauge = field(init=False)

    def __post_init__(self) -> None:
        self.reconcile_total = Counter(
            "workloadpilot_reconcile_total",
            "Total BatchWorkflow reconciliations grouped by trigger and outcome.",
            labelnames=("trigger", "outcome"),
            registry=self.registry,
        )
        self.reconcile_conflicts_total = Counter(
            "workloadpilot_reconcile_conflicts_total",
            "Total optimistic concurrency conflicts encountered during reconciliation.",
            labelnames=("resource",),
            registry=self.registry,
        )
        self.api_retries_total = Counter(
            "workloadpilot_api_retries_total",
            "Total transient Kubernetes API retries executed by the adapter.",
            labelnames=("operation", "reason"),
            registry=self.registry,
        )
        self.jobs_adopted_total = Counter(
            "workloadpilot_jobs_adopted_total",
            "Total existing Kubernetes Jobs safely adopted during recovery or conflict resolution.",
            registry=self.registry,
        )
        self.jobs_rejected_total = Counter(
            "workloadpilot_jobs_rejected_total",
            "Total discovered Kubernetes Jobs rejected due to ownership or label mismatch.",
            labelnames=("reason",),
            registry=self.registry,
        )
        self.workflows_queued_total = Counter(
            "workloadpilot_workflows_queued_total",
            "Total times workflows were queued because max_concurrent_workflows was reached.",
            registry=self.registry,
        )
        self.workflows_admitted_total = Counter(
            "workloadpilot_workflows_admitted_total",
            "Total times queued workflows were admitted when concurrency capacity freed up.",
            registry=self.registry,
        )
        self.stale_state_repairs_total = Counter(
            "workloadpilot_stale_state_repairs_total",
            "Total inconsistent workflow/stage states repaired safely without losing history.",
            labelnames=("reason",),
            registry=self.registry,
        )
        self.security_rejections_total = Counter(
            "workloadpilot_security_rejections_total",
            "Total unsafe workflow, Job, or RBAC configurations rejected by security audits.",
            labelnames=("code",),
            registry=self.registry,
        )
        self.events_emitted_total = Counter(
            "workloadpilot_events_emitted_total",
            "Total sanitized Kubernetes Events emitted by the operator.",
            labelnames=("type", "reason"),
            registry=self.registry,
        )
        self.reconcile_duration_seconds = Histogram(
            "workloadpilot_reconcile_duration_seconds",
            "Latency of BatchWorkflow reconciliation passes in seconds.",
            labelnames=("trigger", "outcome"),
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
            registry=self.registry,
        )
        self.workflows_running = Gauge(
            "workloadpilot_running_workflows",
            "Current number of actively running BatchWorkflow resources.",
            registry=self.registry,
        )
        self.workflows_queued = Gauge(
            "workloadpilot_queued_workflows",
            "Current number of Pending workflows queued due to concurrency limits.",
            registry=self.registry,
        )
        self.leader_status = Gauge(
            "workloadpilot_leader_status",
            "Whether this operator instance currently holds leadership (1=leader, 0=standby).",
            registry=self.registry,
        )
        self.recovery_completed = Gauge(
            "workloadpilot_recovery_completed",
            "Whether startup recovery sweep has completed (1=yes, 0=no).",
            registry=self.registry,
        )

    def record_reconcile(self, *, trigger: str, outcome: str) -> None:
        self.reconcile_total.labels(trigger=trigger, outcome=outcome).inc()

    def record_conflict(self, *, resource: str) -> None:
        self.reconcile_conflicts_total.labels(resource=resource).inc()

    def record_api_retry(self, *, operation: str, reason: str) -> None:
        self.api_retries_total.labels(operation=operation, reason=reason).inc()

    def record_job_adopted(self) -> None:
        self.jobs_adopted_total.inc()

    def record_job_rejected(self, *, reason: str) -> None:
        self.jobs_rejected_total.labels(reason=reason).inc()

    def record_workflow_queued(self) -> None:
        self.workflows_queued_total.inc()

    def record_workflow_admitted(self) -> None:
        self.workflows_admitted_total.inc()

    def record_stale_repair(self, *, reason: str) -> None:
        self.stale_state_repairs_total.labels(reason=reason).inc()

    def record_security_rejection(self, *, code: str) -> None:
        self.security_rejections_total.labels(code=code).inc()

    def record_event_emitted(self, *, event_type: str, reason: str) -> None:
        self.events_emitted_total.labels(type=event_type, reason=reason).inc()

    def observe_reconcile_duration(self, *, trigger: str, outcome: str, seconds: float) -> None:
        self.reconcile_duration_seconds.labels(trigger=trigger, outcome=outcome).observe(
            max(0.0, seconds)
        )

    def set_concurrency_gauges(self, *, running: int, queued: int) -> None:
        self.workflows_running.set(max(0, running))
        self.workflows_queued.set(max(0, queued))

    def set_leader(self, is_leader: bool) -> None:
        self.leader_status.set(1 if is_leader else 0)

    def set_recovery_completed(self, completed: bool) -> None:
        self.recovery_completed.set(1 if completed else 0)

    def render_prometheus(self) -> bytes:
        """Render current metrics in Prometheus text exposition format."""
        return generate_latest(self.registry)


class _QuietWSGIRequestHandler(WSGIRequestHandler):
    """Suppress noisy per-scrape stderr logging from wsgiref."""

    def log_message(self, format: str, *args: object) -> None:
        _ = (format, args)


class MetricsServerHandle:
    """Lifecycle handle for the background Prometheus WSGI metrics HTTP server."""

    def __init__(self, server: WSGIServer, thread: Thread) -> None:
        self._server = server
        self._thread = thread
        self._stopped = False

    @property
    def host(self) -> str:
        addr = self._server.server_address
        return str(addr[0])

    @property
    def port(self) -> int:
        addr = self._server.server_address
        return int(addr[1])

    def stop(self, *, timeout_seconds: float = 5.0) -> None:
        """Shut down the metrics HTTP server gracefully."""
        if self._stopped:
            return
        self._stopped = True
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=max(0.0, timeout_seconds))


def start_metrics_server(
    metrics: OperatorMetrics,
    *,
    host: str = "0.0.0.0",
    port: int = 9090,
) -> MetricsServerHandle:
    """Start a lightweight background HTTP server exposing Prometheus `/metrics`."""
    if not host.strip():
        raise ValueError("host must not be empty")
    if port < 0 or port > 65535:
        raise ValueError("port must be between 0 and 65535")

    wsgi_app = make_wsgi_app(registry=metrics.registry)
    server = make_server(
        host.strip(),
        port,
        wsgi_app,
        handler_class=_QuietWSGIRequestHandler,
    )
    thread = Thread(target=server.serve_forever, name="workloadpilot-metrics", daemon=True)
    thread.start()
    return MetricsServerHandle(server=server, thread=thread)


__all__ = ["MetricsServerHandle", "OperatorMetrics", "start_metrics_server"]
