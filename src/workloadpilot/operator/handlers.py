"""Kopf operator lifecycle, probe, BatchWorkflow, and Job event handlers."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, cast

import kopf

from workloadpilot.config import WorkloadPilotSettings, get_settings
from workloadpilot.domain import API_GROUP, API_VERSION
from workloadpilot.kubernetes import (
    LABEL_MANAGED_BY,
    KubernetesAdapterError,
    KubernetesClientPort,
    OfficialKubernetesAdapter,
    is_retryable_k8s_error,
)
from workloadpilot.observability.logging import configure_logging, get_logger, log_context
from workloadpilot.operator.probes import OperatorHealthState
from workloadpilot.operator.reconciler import ReconcileEvent, ReconcileResult, WorkflowReconciler

WORKFLOW_PLURAL = "batchworkflows"
OPERATOR_FINALIZER = f"{API_GROUP}/finalizer"

logger = get_logger("operator.handlers")


@dataclass(slots=True)
class KopfOperatorRuntime:
    """Mutable runtime container holding operator dependencies for Kopf handlers."""

    settings: WorkloadPilotSettings = field(default_factory=get_settings)
    health: OperatorHealthState = field(default_factory=OperatorHealthState)
    k8s_client: KubernetesClientPort | None = None
    reconciler: WorkflowReconciler | None = None

    def ensure_reconciler(self) -> WorkflowReconciler:
        """Lazily initialize the Kubernetes adapter and WorkflowReconciler."""
        if self.reconciler is None:
            if self.k8s_client is None:
                self.k8s_client = OfficialKubernetesAdapter()
            self.reconciler = WorkflowReconciler(
                self.k8s_client,
                operator_settings=self.settings.operator,
            )
        return self.reconciler

    def reset(self) -> None:
        """Reset runtime state (primarily for tests and graceful shutdown)."""
        self.k8s_client = None
        self.reconciler = None
        self.health = OperatorHealthState()


_RUNTIME = KopfOperatorRuntime()


def get_operator_runtime() -> KopfOperatorRuntime:
    """Return the active KopfOperatorRuntime singleton."""
    return _RUNTIME


def configure_operator_runtime(
    *,
    settings: WorkloadPilotSettings | None = None,
    k8s_client: KubernetesClientPort | None = None,
    reconciler: WorkflowReconciler | None = None,
    health: OperatorHealthState | None = None,
) -> KopfOperatorRuntime:
    """Configure the active operator runtime (used by startup and tests)."""
    if settings is not None:
        _RUNTIME.settings = settings
    if health is not None:
        _RUNTIME.health = health
    if k8s_client is not None:
        _RUNTIME.k8s_client = k8s_client
    if reconciler is not None:
        _RUNTIME.reconciler = reconciler
    elif k8s_client is not None or settings is not None:
        _RUNTIME.reconciler = None
    return _RUNTIME


def apply_kopf_settings(
    kopf_settings: kopf.OperatorSettings,
    app_settings: WorkloadPilotSettings,
) -> None:
    """Configure Kopf OperatorSettings from WorkloadPilotSettings."""
    kopf_settings.persistence.finalizer = OPERATOR_FINALIZER
    kopf_settings.posting.enabled = True
    kopf_settings.posting.reporting_component = "workloadpilot-operator"
    kopf_settings.peering.name = app_settings.operator.peering_name
    kopf_settings.peering.standalone = not app_settings.operator.leader_election_enabled


def _emit_kopf_events(body: Mapping[str, Any], events: tuple[ReconcileEvent, ...]) -> None:
    for ev in events:
        kopf.event(
            cast(kopf.Body, body),
            type=ev.type,
            reason=ev.reason,
            message=ev.message,
        )


def _run_reconcile(
    *,
    body: Mapping[str, Any],
    name: str | None,
    namespace: str | None,
    trigger: str,
) -> ReconcileResult:
    runtime = get_operator_runtime()
    reconciler = runtime.ensure_reconciler()
    wf_name = name or str((body.get("metadata") or {}).get("name") or "unknown")
    ns = namespace or str((body.get("metadata") or {}).get("namespace") or "default")

    with log_context(workflow_name=wf_name, namespace=ns, trigger=trigger):
        try:
            result = reconciler.reconcile(body, trigger=trigger)
        except KubernetesAdapterError as exc:
            runtime.health.record_reconcile_error(str(exc))
            if is_retryable_k8s_error(exc):
                raise kopf.TemporaryError(str(exc), delay=5) from exc
            raise kopf.PermanentError(str(exc)) from exc

        runtime.health.record_reconcile_success()
        _emit_kopf_events(body, result.events)
        return result


@kopf.on.startup()
def on_startup(settings: kopf.OperatorSettings, **kwargs: Any) -> None:
    """Initialize structured logging, Kopf settings, adapter, and readiness probe."""
    _ = kwargs
    runtime = get_operator_runtime()
    configure_logging(
        level=runtime.settings.observability.log_level,
        log_format=runtime.settings.observability.log_format,
    )
    apply_kopf_settings(settings, runtime.settings)
    runtime.ensure_reconciler()
    runtime.health.mark_started(ready=True)
    logger.info(
        "WorkloadPilot Kopf operator started",
        extra={
            "namespace": runtime.settings.operator.namespace or "*",
            "leader_election": runtime.settings.operator.leader_election_enabled,
            "reconcile_interval_seconds": runtime.settings.operator.reconcile_interval_seconds,
        },
    )


@kopf.on.cleanup()
def on_cleanup(**kwargs: Any) -> None:
    """Mark operator shutting down cleanly on termination signals."""
    _ = kwargs
    runtime = get_operator_runtime()
    runtime.health.mark_shutting_down()
    logger.info("WorkloadPilot Kopf operator shutting down gracefully")


@kopf.on.probe(id="healthz")
def probe_healthz(**kwargs: Any) -> dict[str, Any]:
    """Liveness probe exposed by Kopf HTTP probe server."""
    _ = kwargs
    return get_operator_runtime().health.liveness_status()


@kopf.on.probe(id="readyz")
def probe_readyz(**kwargs: Any) -> dict[str, Any]:
    """Readiness probe exposed by Kopf HTTP probe server."""
    _ = kwargs
    return get_operator_runtime().health.readiness_status()


@kopf.on.create(API_GROUP, API_VERSION, WORKFLOW_PLURAL)
def on_create(
    body: Mapping[str, Any],
    name: str | None = None,
    namespace: str | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Handle BatchWorkflow creation."""
    _ = kwargs
    result = _run_reconcile(body=body, name=name, namespace=namespace, trigger="create")
    return {"phase": result.workflow_status.phase.value}


@kopf.on.update(API_GROUP, API_VERSION, WORKFLOW_PLURAL)
def on_update(
    body: Mapping[str, Any],
    name: str | None = None,
    namespace: str | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Handle BatchWorkflow spec updates, including suspend and resume."""
    _ = kwargs
    result = _run_reconcile(body=body, name=name, namespace=namespace, trigger="update")
    return {"phase": result.workflow_status.phase.value}


@kopf.on.resume(API_GROUP, API_VERSION, WORKFLOW_PLURAL)
def on_resume(
    body: Mapping[str, Any],
    name: str | None = None,
    namespace: str | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Recover existing BatchWorkflow state on operator startup/restart."""
    _ = kwargs
    result = _run_reconcile(body=body, name=name, namespace=namespace, trigger="resume")
    return {"phase": result.workflow_status.phase.value}


@kopf.on.delete(API_GROUP, API_VERSION, WORKFLOW_PLURAL)
def on_delete(
    body: Mapping[str, Any],
    name: str | None = None,
    namespace: str | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Clean up Jobs belonging to a deleted BatchWorkflow."""
    _ = kwargs
    runtime = get_operator_runtime()
    reconciler = runtime.ensure_reconciler()
    wf_name = name or str((body.get("metadata") or {}).get("name") or "unknown")
    ns = namespace or str((body.get("metadata") or {}).get("namespace") or "default")

    with log_context(workflow_name=wf_name, namespace=ns, trigger="delete"):
        try:
            deleted = reconciler.handle_delete(body)
        except KubernetesAdapterError as exc:
            runtime.health.record_reconcile_error(str(exc))
            if is_retryable_k8s_error(exc):
                raise kopf.TemporaryError(str(exc), delay=5) from exc
            raise kopf.PermanentError(str(exc)) from exc
    return {"deletedJobs": list(deleted)}


@kopf.on.timer(
    API_GROUP,
    API_VERSION,
    WORKFLOW_PLURAL,
    interval=30.0,
    idle=5.0,
)
def on_timer(
    body: Mapping[str, Any],
    name: str | None = None,
    namespace: str | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Periodic reconciliation for retry backoff expiry, deadlines, and drift recovery."""
    _ = kwargs
    result = _run_reconcile(body=body, name=name, namespace=namespace, trigger="timer")
    return {"phase": result.workflow_status.phase.value}


@kopf.on.event("batch", "v1", "jobs", labels={LABEL_MANAGED_BY: "workloadpilot"})
def on_job_event(
    body: Mapping[str, Any],
    name: str | None = None,
    namespace: str | None = None,
    **kwargs: Any,
) -> None:
    """Reactively reconcile parent BatchWorkflow when a managed Job updates."""
    _ = kwargs
    runtime = get_operator_runtime()
    reconciler = runtime.ensure_reconciler()
    job_name = name or str((body.get("metadata") or {}).get("name") or "unknown")
    ns = namespace or str((body.get("metadata") or {}).get("namespace") or "default")

    with log_context(job_name=job_name, namespace=ns, trigger="job-event"):
        try:
            result = reconciler.handle_child_job_event(body)
        except KubernetesAdapterError as exc:
            runtime.health.record_reconcile_error(str(exc))
            logger.warning("Transient error during child Job event", extra={"error": str(exc)})
            return
        if result is not None:
            runtime.health.record_reconcile_success()


__all__ = [
    "OPERATOR_FINALIZER",
    "WORKFLOW_PLURAL",
    "KopfOperatorRuntime",
    "apply_kopf_settings",
    "configure_operator_runtime",
    "get_operator_runtime",
    "on_cleanup",
    "on_create",
    "on_delete",
    "on_job_event",
    "on_resume",
    "on_startup",
    "on_timer",
    "on_update",
    "probe_healthz",
    "probe_readyz",
]
