"""Unit tests for M08 global concurrency queueing, FIFO admission, and Lease coordination."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

from kubernetes import client
from kubernetes.client.exceptions import ApiException

from workloadpilot.domain import API_GROUP_VERSION, WORKFLOW_KIND, WorkflowPhase
from workloadpilot.operator.coordination import (
    KubernetesLeaseCoordinator,
    SingleActiveReconcilerGuard,
)
from workloadpilot.operator.reconciler import WorkflowReconciler
from workloadpilot.operator.settings import OperatorSettings


class _InMemoryCluster:
    def __init__(self) -> None:
        self.workflows: dict[tuple[str, str], dict[str, Any]] = {}
        self.jobs: dict[tuple[str, str], client.V1Job] = {}
        self.rv_counter = 1

    def add_workflow(self, raw: dict[str, Any]) -> None:
        meta = raw["metadata"]
        stored = copy.deepcopy(raw)
        stored["metadata"].setdefault("resourceVersion", str(self.rv_counter))
        self.rv_counter += 1
        self.workflows[(meta.get("namespace", "default"), meta["name"])] = stored

    def create_job(self, namespace: str, job: client.V1Job) -> client.V1Job:
        assert job.metadata and job.metadata.name
        self.jobs[(namespace, job.metadata.name)] = job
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
            and j.metadata.labels.get("workflows.workloadpilot.dev/workflow") == workflow_name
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
        key = (namespace, name)
        wf = self.workflows[key]
        status_dict = copy.deepcopy(status_payload.get("status", status_payload))
        wf["status"] = status_dict
        self.rv_counter += 1
        wf["metadata"]["resourceVersion"] = str(self.rv_counter)
        return copy.deepcopy(wf)

    def list_job_pods(self, namespace: str, job_name: str) -> list[client.V1Pod]:
        _ = (namespace, job_name)
        return []


def _wf(name: str, created_ts: str, status: dict[str, Any] | None = None) -> dict[str, Any]:
    raw: dict[str, Any] = {
        "apiVersion": API_GROUP_VERSION,
        "kind": WORKFLOW_KIND,
        "metadata": {
            "name": name,
            "namespace": "default",
            "uid": f"uid-{name}",
            "generation": 1,
            "creationTimestamp": created_ts,
        },
        "spec": {"stages": [{"name": "step", "image": "python:3.12-slim"}]},
    }
    if status is not None:
        raw["status"] = status
    return raw


def test_global_concurrency_queues_pending_and_admits_fifo_without_blocking_running() -> None:
    cluster = _InMemoryCluster()
    running_wf = _wf(
        "wf-running",
        "2026-12-18T10:00:00Z",
        status={
            "phase": "Running",
            "activeStages": 1,
            "stages": {"step": {"phase": "Running", "attempts": 1}},
        },
    )
    wf_queued_1 = _wf("wf-q1", "2026-12-18T10:01:00Z")
    wf_queued_2 = _wf("wf-q2", "2026-12-18T10:02:00Z")

    cluster.add_workflow(running_wf)
    cluster.add_workflow(wf_queued_1)
    cluster.add_workflow(wf_queued_2)
    cluster.create_job(
        "default",
        client.V1Job(
            metadata=client.V1ObjectMeta(
                name="wf-running-step-a1",
                namespace="default",
                labels={
                    "app.kubernetes.io/managed-by": "workloadpilot",
                    "workflows.workloadpilot.dev/workflow": "wf-running",
                    "workflows.workloadpilot.dev/stage": "step",
                    "workflows.workloadpilot.dev/attempt": "1",
                },
                annotations={"workflows.workloadpilot.dev/workflow-uid": "uid-wf-running"},
            ),
            status=client.V1JobStatus(active=1),
        ),
    )

    reconciler = WorkflowReconciler(
        cluster,
        operator_settings=OperatorSettings(max_concurrent_workflows=1),
        clock=lambda: datetime(2026, 12, 18, 10, 5, 0, tzinfo=UTC),
    )

    # Already-running workflow is NEVER blocked
    res_running = reconciler.reconcile(cluster.get_workflow("default", "wf-running") or {})
    assert res_running.queued is False

    # New pending workflows are queued because running=1 == limit=1
    res_q1 = reconciler.reconcile(cluster.get_workflow("default", "wf-q1") or {})
    assert res_q1.queued is True
    assert res_q1.workflow_status.phase == WorkflowPhase.PENDING
    assert any(e.reason == "WorkflowQueued" for e in res_q1.events)
    assert res_q1.created_jobs == ()

    res_q2 = reconciler.reconcile(cluster.get_workflow("default", "wf-q2") or {})
    assert res_q2.queued is True

    # Mark wf-running Succeeded -> opens 1 slot -> FIFO admits wf-q1, keeps wf-q2 queued
    cluster.patch_workflow_status(
        "default",
        "wf-running",
        {"status": {"phase": "Succeeded", "activeStages": 0, "succeededStages": 1}},
    )
    admitted = reconciler.admit_queued_workflows()
    assert [r.workflow_name for r in admitted] == ["wf-q1"]
    assert len(admitted[0].created_jobs) == 1
    assert any(e.reason == "WorkflowAdmitted" for e in admitted[0].events)

    q2_after = cluster.get_workflow("default", "wf-q2") or {}
    assert q2_after["status"]["phase"] == "Pending"


def test_kubernetes_lease_coordinator_acquire_takeover_conflict_and_release() -> None:
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
    coord_api = MagicMock()
    coordinator = KubernetesLeaseCoordinator(
        lease_name="workloadpilot-leader",
        namespace="workloadpilot-system",
        holder_id="replica-a",
        coordination_api=coord_api,
        lease_duration_seconds=30,
        clock=lambda: now,
    )

    # First acquire creates lease on 404
    coord_api.read_namespaced_lease.side_effect = ApiException(status=404, reason="NotFound")
    assert coordinator.acquire() is True
    assert coordinator.is_leader() is True
    coord_api.create_namespaced_lease.assert_called_once()

    # Non-expired lease held by replica-b denies leadership
    coord_api.read_namespaced_lease.side_effect = None
    coord_api.read_namespaced_lease.return_value = client.V1Lease(
        metadata=client.V1ObjectMeta(name="workloadpilot-leader", resource_version="10"),
        spec=client.V1LeaseSpec(
            holder_identity="replica-b",
            lease_duration_seconds=30,
            renew_time=now - timedelta(seconds=5),
        ),
    )
    assert coordinator.acquire() is False
    assert coordinator.is_leader() is False

    # Expired lease held by replica-b can be taken over
    coord_api.read_namespaced_lease.return_value = client.V1Lease(
        metadata=client.V1ObjectMeta(name="workloadpilot-leader", resource_version="11"),
        spec=client.V1LeaseSpec(
            holder_identity="replica-b",
            lease_duration_seconds=30,
            renew_time=now - timedelta(seconds=45),
            lease_transitions=1,
        ),
    )
    assert coordinator.acquire() is True
    assert coordinator.is_leader() is True

    # Graceful release vacates holder_identity
    coord_api.read_namespaced_lease.return_value = client.V1Lease(
        metadata=client.V1ObjectMeta(name="workloadpilot-leader", resource_version="12"),
        spec=client.V1LeaseSpec(
            holder_identity="replica-a",
            lease_duration_seconds=30,
            renew_time=now,
            lease_transitions=2,
        ),
    )
    coordinator.release()
    assert coordinator.is_leader() is False
    released_body = coord_api.replace_namespaced_lease.call_args.kwargs["body"]
    assert released_body.spec.holder_identity == ""


def test_non_leader_defers_reconciliation() -> None:
    cluster = _InMemoryCluster()
    cluster.add_workflow(_wf("wf-1", "2026-12-18T10:00:00Z"))
    guard = SingleActiveReconcilerGuard(holder_id="replica-standby")
    # Guard not acquired -> not leader

    reconciler = WorkflowReconciler(cluster, coordinator=guard)
    result = reconciler.reconcile(cluster.get_workflow("default", "wf-1") or {})
    assert result.deferred is True
    assert result.created_jobs == ()
    assert any(e.reason == "DeferredNotLeader" for e in result.events)
