"""Kopf operator package with lazy public exports."""

from importlib import import_module
from typing import Any

_EXPORTS: dict[str, tuple[str, str]] = {
    "build_kopf_settings": ("app", "build_kopf_settings"),
    "main": ("app", "main"),
    "run_operator": ("app", "run_operator"),
    "OPERATOR_FINALIZER": ("handlers", "OPERATOR_FINALIZER"),
    "WORKFLOW_PLURAL": ("handlers", "WORKFLOW_PLURAL"),
    "KopfOperatorRuntime": ("handlers", "KopfOperatorRuntime"),
    "apply_kopf_settings": ("handlers", "apply_kopf_settings"),
    "configure_operator_runtime": ("handlers", "configure_operator_runtime"),
    "get_operator_runtime": ("handlers", "get_operator_runtime"),
    "on_cleanup": ("handlers", "on_cleanup"),
    "on_create": ("handlers", "on_create"),
    "on_delete": ("handlers", "on_delete"),
    "on_job_event": ("handlers", "on_job_event"),
    "on_resume": ("handlers", "on_resume"),
    "on_startup": ("handlers", "on_startup"),
    "on_timer": ("handlers", "on_timer"),
    "on_update": ("handlers", "on_update"),
    "probe_healthz": ("handlers", "probe_healthz"),
    "probe_readyz": ("handlers", "probe_readyz"),
    "OperatorHealthState": ("probes", "OperatorHealthState"),
    "ReconcileEvent": ("reconciler", "ReconcileEvent"),
    "ReconcileResult": ("reconciler", "ReconcileResult"),
    "WorkflowReconciler": ("reconciler", "WorkflowReconciler"),
    "KubernetesLeaseCoordinator": ("coordination", "KubernetesLeaseCoordinator"),
    "ReconcilerLeaseProtocol": ("coordination", "ReconcilerLeaseProtocol"),
    "SingleActiveReconcilerGuard": ("coordination", "SingleActiveReconcilerGuard"),
    "JobDiscoveryReport": ("recovery", "JobDiscoveryReport"),
    "JobOwnershipResult": ("recovery", "JobOwnershipResult"),
    "StaleStateRepair": ("recovery", "StaleStateRepair"),
    "discover_workflow_jobs": ("recovery", "discover_workflow_jobs"),
    "repair_stale_stage_status": ("recovery", "repair_stale_stage_status"),
    "repair_workflow_started_at": ("recovery", "repair_workflow_started_at"),
    "verify_job_ownership": ("recovery", "verify_job_ownership"),
    "OperatorMetrics": ("workloadpilot.observability.metrics", "OperatorMetrics"),
    "OperatorSettings": ("settings", "OperatorSettings"),
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    """Load public operator exports only when requested."""
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    module_name, attribute_name = _EXPORTS[name]
    target = module_name if module_name.startswith("workloadpilot.") else f".{module_name}"
    module = import_module(target, None if module_name.startswith("workloadpilot.") else __name__)
    value = getattr(module, attribute_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Return available public package attributes."""
    return sorted(set(globals()) | set(__all__))
