"""Prometheus metrics for WorkloadPilot operator reliability and recovery."""

from __future__ import annotations

from dataclasses import dataclass, field

from prometheus_client import CollectorRegistry, Counter, Gauge, generate_latest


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


__all__ = ["OperatorMetrics"]
