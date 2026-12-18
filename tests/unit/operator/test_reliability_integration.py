"""Integration tests for M08 duplicate events, conflicts, shutdown draining, and metrics."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, cast
from unittest.mock import patch

from kubernetes import client

from workloadpilot.domain import API_GROUP_VERSION, WORKFLOW_KIND, WorkflowPhase
from workloadpilot.kubernetes import (
    ANNOTATION_WORKFLOW_UID,
    LABEL_ATTEMPT,
    LABEL_MANAGED_BY,
    LABEL_STAGE,
    LABEL_WORKFLOW,
    KubernetesConflictError,
)
from workloadpilot.observability.metrics import OperatorMetrics
from workloadpilot.operator.coordination import SingleActiveReconcilerGuard
from workloadpilot.operator.handlers import (
    configure_operator_runtime,
    get_operator_runtime,
    on_cleanup,
    on_startup,
)
from workloadpilot.operator.probes import OperatorHealthState
from workloadpilot.operator.reconciler import WorkflowReconciler


class _ConflictOnceCluster:
    def __init__(self) -> None:
        self.workflows: dict[tuple[str, str], dict[str, Any]] = {}
        self.jobs: dict[tuple[str, str], client.V1Job] = {}
        self.conflict_once = False
        self.patch_count = 0

    def add_workflow(self, raw: dict[str, Any]) -> None:
        meta = raw["metadata"]
        self.workflows[(meta.get("namespace", "default"), meta["name"])] = copy.deepcopy(raw)

    def create_job(self, namespace: str, job: client.V1Job) -> client.V1Job:
        assert job.metadata and job.metadata.name
        key = (namespace, job.metadata.name)
        if key in self.jobs:
            raise KubernetesConflictError(f"job {job.metadata.name} already exists")
        self.jobs[key] = job
        return job

    def get_job(self, namespace: str, name: str) -> client.V1Job | None:
        return self.jobs.get((namespace, name))

    def list_workflow_jobs(
        self, namespace: str, workflow_name: str, *, stage_name: str | None = None
    ) -> list[client.V1Job]:
        _ = stage_name
        return [
            j
            for (ns, _), j in self.jobs.items()
            if ns == namespace
            and j.metadata
            and j.metadata.labels
            and j.metadata.labels.get(LABEL_WORKFLOW) == workflow_name
        ]

    def delete_job(
        self, namespace: str, name: str, *, propagation_policy: str = "Background"
    ) -> bool:
        _ = propagation_policy
        return self.jobs.pop((namespace, name), None) is not None

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None:
        item = self.workflows.get((namespace, name))
        return copy.deepcopy(item) if item is not None else None

    def list_workflows(self, namespace: str | None = None) -> list[dict[str, Any]]:
        return [
            copy.deepcopy(w)
            for (ns, _), w in self.workflows.items()
            if namespace is None or ns == namespace
        ]

    def patch_workflow_status(
        self, namespace: str, name: str, status_payload: Mapping[str, Any]
    ) -> dict[str, Any]:
        self.patch_count += 1
        if self.conflict_once:
            self.conflict_once = False
            raise KubernetesConflictError("resourceVersion conflict")
        wf = self.workflows[(namespace, name)]
        wf["status"] = copy.deepcopy(status_payload["status"])
        wf["metadata"]["resourceVersion"] = str(self.patch_count + 1)
        return copy.deepcopy(wf)

    def list_job_pods(self, namespace: str, job_name: str) -> list[client.V1Pod]:
        _ = (namespace, job_name)
        return []


def test_duplicate_events_and_status_conflict_retry_are_idempotent() -> None:
    cluster = _ConflictOnceCluster()
    raw = {
        "apiVersion": API_GROUP_VERSION,
        "kind": WORKFLOW_KIND,
        "metadata": {
            "name": "pipeline",
            "namespace": "default",
            "uid": "uid-pipe",
            "generation": 1,
            "resourceVersion": "1",
        },
        "spec": {"stages": [{"name": "build", "image": "python:3.12-slim"}]},
    }
    cluster.add_workflow(raw)
    cluster.conflict_once = True

    metrics = OperatorMetrics()
    reconciler = WorkflowReconciler(
        cluster,
        clock=lambda: datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC),
        metrics=metrics,
    )

    first = reconciler.reconcile(raw, trigger="create")
    # Job created once, conflict recovered cleanly via fresh read & status patched on retry
    assert len(cluster.jobs) == 1
    assert first.workflow_status.phase == WorkflowPhase.RUNNING
    assert first.workflow_status.stages["build"].attempts == 1
    assert cluster.patch_count == 2

    # Duplicate event with stale copy must NOT create a second Job or increment attempts
    second = reconciler.reconcile(raw, trigger="update")
    assert len(cluster.jobs) == 1
    assert second.workflow_status.stages["build"].attempts == 1

    rendered = metrics.render_prometheus().decode("utf-8")
    assert "workloadpilot_reconcile_conflicts_total" in rendered
    assert "workloadpilot_jobs_adopted_total" in rendered


def test_handle_delete_refuses_to_delete_unowned_job() -> None:
    cluster = _ConflictOnceCluster()
    raw = {
        "apiVersion": API_GROUP_VERSION,
        "kind": WORKFLOW_KIND,
        "metadata": {"name": "pipeline", "namespace": "default", "uid": "uid-new"},
        "spec": {"stages": [{"name": "build", "image": "python:3.12-slim"}]},
    }
    cluster.add_workflow(raw)
    owned = client.V1Job(
        metadata=client.V1ObjectMeta(
            name="pipeline-build-a1",
            namespace="default",
            labels={
                LABEL_MANAGED_BY: "workloadpilot",
                LABEL_WORKFLOW: "pipeline",
                LABEL_STAGE: "build",
                LABEL_ATTEMPT: "1",
            },
            annotations={ANNOTATION_WORKFLOW_UID: "uid-new"},
        )
    )
    unowned = client.V1Job(
        metadata=client.V1ObjectMeta(
            name="pipeline-build-stale",
            namespace="default",
            labels={
                LABEL_MANAGED_BY: "workloadpilot",
                LABEL_WORKFLOW: "pipeline",
                LABEL_STAGE: "build",
                LABEL_ATTEMPT: "1",
            },
            annotations={ANNOTATION_WORKFLOW_UID: "uid-old"},
        )
    )
    cluster.jobs[("default", "pipeline-build-a1")] = owned
    cluster.jobs[("default", "pipeline-build-stale")] = unowned

    reconciler = WorkflowReconciler(cluster)
    deleted = reconciler.handle_delete(raw)
    assert deleted == ("pipeline-build-a1",)
    assert ("default", "pipeline-build-stale") in cluster.jobs


def test_startup_recovery_and_graceful_shutdown_release_coordinator() -> None:
    cluster = _ConflictOnceCluster()
    cluster.add_workflow(
        {
            "apiVersion": API_GROUP_VERSION,
            "kind": WORKFLOW_KIND,
            "metadata": {"name": "wf-recover", "namespace": "default", "uid": "uid-r"},
            "spec": {"stages": [{"name": "run", "image": "python:3.12-slim"}]},
        }
    )
    runtime = get_operator_runtime()
    runtime.reset()
    guard = SingleActiveReconcilerGuard(holder_id="test-replica")
    metrics = OperatorMetrics()
    configure_operator_runtime(
        k8s_client=cluster,
        coordinator=guard,
        health=OperatorHealthState(),
        metrics=metrics,
    )

    kopf_settings = patch("kopf.OperatorSettings").start()
    try:
        cast(Any, on_startup)(settings=kopf_settings)
        assert guard.is_leader() is True
        assert runtime.health.recovery_completed is True
        assert runtime.health.readiness_status()["ready"] is True
        assert len(cluster.jobs) == 1

        cast(Any, on_cleanup)()
        assert guard.is_leader() is False
        assert runtime.health.shutting_down is True
        assert runtime.health.readiness_status()["ready"] is False
    finally:
        patch.stopall()
        runtime.reset()
