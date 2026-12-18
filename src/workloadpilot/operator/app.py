"""Kopf operator entrypoint and lifecycle runner for WorkloadPilot."""

from __future__ import annotations

import asyncio
import os
import threading
from typing import Any

import kopf

from workloadpilot.config import WorkloadPilotSettings, get_settings
from workloadpilot.kubernetes import OfficialKubernetesAdapter, load_kubernetes_api_client
from workloadpilot.observability.logging import configure_logging, get_logger
from workloadpilot.observability.metrics import OperatorMetrics, start_metrics_server
from workloadpilot.operator import handlers
from workloadpilot.operator.coordination import (
    KubernetesLeaseCoordinator,
    ReconcilerLeaseProtocol,
    SingleActiveReconcilerGuard,
)
from workloadpilot.operator.handlers import apply_kopf_settings, configure_operator_runtime

logger = get_logger("operator.app")


def build_kopf_settings(app_settings: WorkloadPilotSettings) -> kopf.OperatorSettings:
    """Create a configured `kopf.OperatorSettings` instance from application settings."""
    kopf_settings = kopf.OperatorSettings()
    apply_kopf_settings(kopf_settings, app_settings)
    return kopf_settings


def run_operator(
    app_settings: WorkloadPilotSettings | None = None,
    *,
    stop_flag: asyncio.Event | threading.Event | None = None,
    ready_flag: asyncio.Event | threading.Event | None = None,
    registry: kopf.OperatorRegistry | None = None,
    skip_kube_login: bool = False,
) -> None:
    """Initialize configuration, Kubernetes client, and run the Kopf operator loop."""
    resolved_settings = app_settings if app_settings is not None else get_settings()
    configure_logging(
        level=resolved_settings.observability.log_level,
        log_format=resolved_settings.observability.log_format,
    )

    api_client = None
    if not skip_kube_login:
        api_client = load_kubernetes_api_client(
            in_cluster=resolved_settings.in_cluster,
            kubeconfig_path=resolved_settings.kubeconfig_path,
        )

    metrics = OperatorMetrics()
    adapter = OfficialKubernetesAdapter(
        api_client=api_client,
        on_retry=lambda op, reason, _attempt, _delay: metrics.record_api_retry(
            operation=op, reason=reason
        ),
    )
    holder_id = os.environ.get("HOSTNAME") or f"pid-{os.getpid()}"
    lease_namespace = (
        resolved_settings.operator.namespace
        or os.environ.get("POD_NAMESPACE")
        or "workloadpilot-system"
    )
    coordinator: ReconcilerLeaseProtocol
    if resolved_settings.operator.leader_election_enabled and not skip_kube_login:
        coordinator = KubernetesLeaseCoordinator(
            lease_name=resolved_settings.operator.peering_name,
            namespace=lease_namespace,
            holder_id=holder_id,
            api_client=api_client,
        )
    else:
        coordinator = SingleActiveReconcilerGuard(holder_id=holder_id)

    configure_operator_runtime(
        settings=resolved_settings,
        k8s_client=adapter,
        coordinator=coordinator,
        metrics=metrics,
    )
    runtime = handlers.get_operator_runtime()
    if resolved_settings.observability.metrics_enabled and not skip_kube_login:
        runtime.metrics_server = start_metrics_server(
            metrics,
            host="0.0.0.0",
            port=resolved_settings.observability.metrics_port,
        )

    # Ensure handler decorators module is imported and bound to the global registry
    _ = handlers.on_create
    kopf_settings = build_kopf_settings(resolved_settings)

    target_namespace = resolved_settings.operator.namespace
    clusterwide = target_namespace is None
    liveness_endpoint = f"http://0.0.0.0:{resolved_settings.operator.liveness_port}/healthz"

    logger.info(
        "Launching Kopf operator runner",
        extra={
            "clusterwide": clusterwide,
            "namespace": target_namespace or "*",
            "liveness_endpoint": liveness_endpoint,
        },
    )

    run_kwargs: dict[str, Any] = {
        "settings": kopf_settings,
        "standalone": not resolved_settings.operator.leader_election_enabled,
        "peering_name": resolved_settings.operator.peering_name,
        "liveness_endpoint": liveness_endpoint,
        "clusterwide": clusterwide,
        "stop_flag": stop_flag,
        "ready_flag": ready_flag,
    }
    if target_namespace is not None:
        run_kwargs["namespace"] = target_namespace
    if registry is not None:
        run_kwargs["registry"] = registry

    kopf.run(**run_kwargs)


def main() -> None:
    """CLI entrypoint for launching the WorkloadPilot operator."""
    run_operator()


if __name__ == "__main__":  # pragma: no cover
    main()

__all__ = [
    "build_kopf_settings",
    "main",
    "run_operator",
]
