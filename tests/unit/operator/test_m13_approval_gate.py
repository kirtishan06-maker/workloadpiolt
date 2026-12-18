"""Integration tests for M13 human approval gate enforcement in WorkflowReconciler."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from kubernetes import client

from workloadpilot.domain import (
    API_GROUP,
    API_GROUP_VERSION,
    WORKFLOW_KIND,
    StagePhase,
    WorkflowPhase,
)
from workloadpilot.operator.reconciler import WorkflowReconciler


class _ApprovalCluster:
    def __init__(self) -> None:
        self.workflows: dict[tuple[str, str], dict[str, Any]] = {}
        self.jobs: dict[tuple[str, str], client.V1Job] = {}

    def add(self, raw: dict[str, Any]) -> None:
        meta = raw["metadata"]
        self.workflows[(meta.get("namespace", "default"), meta["name"])] = copy.deepcopy(raw)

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
            and j.metadata.labels.get(f"{API_GROUP}/workflow") == workflow_name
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
        wf = self.workflows[(namespace, name)]
        wf["status"] = copy.deepcopy(dict(status_payload.get("status", status_payload)))
        return copy.deepcopy(wf)

    def list_job_pods(self, namespace: str, job_name: str) -> list[client.V1Pod]:
        _ = (namespace, job_name)
        return []


def test_reconciler_enforces_approval_gate_approve_and_reject() -> None:
    cluster = _ApprovalCluster()
    raw: dict[str, Any] = {
        "apiVersion": API_GROUP_VERSION,
        "kind": WORKFLOW_KIND,
        "metadata": {"name": "gated-wf", "namespace": "default", "uid": "uid-gated"},
        "spec": {
            "stages": [
                {
                    "name": "deploy",
                    "image": "ghcr.io/example/deploy:1.0.0",
                    "requiresApproval": True,
                }
            ]
        },
    }
    cluster.add(raw)
    reconciler = WorkflowReconciler(
        cluster,
        clock=lambda: datetime(2026, 12, 19, 1, 0, 0, tzinfo=UTC),
    )

    # 1. Without approval -> paused in WaitingApproval, zero Jobs created
    waiting = reconciler.reconcile(cluster.get_workflow("default", "gated-wf") or {})
    assert waiting.workflow_status.stages["deploy"].phase == StagePhase.WAITING_APPROVAL
    assert waiting.created_jobs == ()
    assert any(e.reason == "WaitingApproval" for e in waiting.events)

    # 2. Approve annotation -> transitions to Ready/Running and schedules Job
    cluster.workflows[("default", "gated-wf")]["metadata"]["annotations"] = {
        f"{API_GROUP}/approved-stages": "deploy"
    }
    approved = reconciler.reconcile(cluster.get_workflow("default", "gated-wf") or {})
    assert approved.workflow_status.stages["deploy"].phase == StagePhase.RUNNING
    assert len(approved.created_jobs) == 1

    # 3. Separate workflow rejected at approval gate -> stage Failed, zero Jobs created
    rejected_wf = copy.deepcopy(raw)
    rejected_wf["metadata"]["name"] = "rejected-wf"
    rejected_wf["metadata"]["uid"] = "uid-rejected"
    rejected_wf["metadata"]["annotations"] = {f"{API_GROUP}/rejected-stages": "deploy"}
    cluster.add(rejected_wf)

    rejected = reconciler.reconcile(cluster.get_workflow("default", "rejected-wf") or {})
    assert rejected.workflow_status.stages["deploy"].phase == StagePhase.FAILED
    assert rejected.workflow_status.phase == WorkflowPhase.FAILED
    assert rejected.created_jobs == ()
    assert any(e.reason == "ApprovalRejected" for e in rejected.events)
