"""Tests for the M07 BatchWorkflow reconciler."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from typing import Any

import pytest
from kubernetes import client

from workloadpilot.domain import (
    BatchWorkflow,
    WorkflowMetadata,
    WorkflowSpec,
    WorkflowStage,
)
from workloadpilot.kubernetes import (
    LABEL_STAGE,
    LABEL_WORKFLOW,
    build_stage_job,
)
from workloadpilot.operator.reconciler import WorkflowReconciler


class FakeKubernetesClient:
    """In-memory implementation of the KubernetesClientPort."""

    def __init__(self) -> None:
        self.jobs: dict[tuple[str, str], client.V1Job] = {}
        self.workflows: dict[tuple[str, str], dict[str, Any]] = {}
        self.created_jobs: list[str] = []
        self.deleted_jobs: list[str] = []
        self.status_patches: list[dict[str, Any]] = []
        self.pods: dict[str, list[client.V1Pod]] = {}

    def create_job(self, namespace: str, job: client.V1Job) -> client.V1Job:
        assert job.metadata is not None
        assert job.metadata.name is not None
        key = (namespace, job.metadata.name)
        if key in self.jobs:
            from workloadpilot.kubernetes import KubernetesConflictError

            raise KubernetesConflictError("Job already exists")
        self.jobs[key] = job
        self.created_jobs.append(job.metadata.name)
        return job

    def get_job(self, namespace: str, name: str) -> client.V1Job | None:
        return self.jobs.get((namespace, name))

    def list_workflow_jobs(
        self,
        namespace: str,
        workflow_name: str,
        *,
        stage_name: str | None = None,
    ) -> list[client.V1Job]:
        result: list[client.V1Job] = []
        for (job_namespace, _), job in self.jobs.items():
            if job_namespace != namespace or job.metadata is None:
                continue
            labels = job.metadata.labels or {}
            if labels.get(LABEL_WORKFLOW) != workflow_name:
                continue
            if stage_name is not None and labels.get(LABEL_STAGE) != stage_name:
                continue
            result.append(job)
        return result

    def delete_job(
        self,
        namespace: str,
        name: str,
        *,
        propagation_policy: str = "Background",
    ) -> bool:
        del propagation_policy
        job = self.jobs.pop((namespace, name), None)
        if job is None:
            return False
        self.deleted_jobs.append(name)
        return True

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None:
        return self.workflows.get((namespace, name))

    def list_workflows(self, namespace: str | None = None) -> list[dict[str, Any]]:
        return [
            workflow
            for (workflow_namespace, _), workflow in self.workflows.items()
            if namespace is None or namespace == workflow_namespace
        ]

    def patch_workflow_status(
        self,
        namespace: str,
        name: str,
        status_payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        workflow = self.workflows[(namespace, name)]
        status = status_payload.get("status", status_payload)
        workflow["status"] = deepcopy(dict(status))
        self.status_patches.append(deepcopy(dict(status)))
        return {"status": deepcopy(dict(status))}

    def list_job_pods(self, namespace: str, job_name: str) -> list[client.V1Pod]:
        del namespace
        return self.pods.get(job_name, [])


def make_workflow() -> BatchWorkflow:
    return BatchWorkflow(
        metadata=WorkflowMetadata(
            name="reconcile-demo",
            namespace="default",
            uid="reconcile-demo-uid",
            generation=1,
        ),
        spec=WorkflowSpec(
            stages=[
                WorkflowStage(
                    name="prepare",
                    image="python:3.12-slim",
                    command=["python"],
                    args=["prepare.py"],
                ),
                WorkflowStage(
                    name="process",
                    image="python:3.12-slim",
                    command=["python"],
                    args=["process.py"],
                    depends_on=["prepare"],
                ),
            ]
        ),
    )


def make_client_with_workflow() -> tuple[FakeKubernetesClient, dict[str, Any]]:
    fake = FakeKubernetesClient()
    raw = make_workflow().to_k8s_dict(include_status=False)
    fake.workflows[("default", "reconcile-demo")] = deepcopy(raw)
    return fake, fake.workflows[("default", "reconcile-demo")]


@pytest.mark.unit
def test_reconcile_schedules_only_root_stage() -> None:
    fake, raw = make_client_with_workflow()
    reconciler = WorkflowReconciler(fake)

    result = reconciler.reconcile(raw)

    assert len(result.created_jobs) == 1
    assert result.workflow_status.stages["prepare"].phase.value == "Running"
    assert result.workflow_status.stages["process"].phase.value in {
        "Pending",
        "Ready",
    }
    assert len(fake.created_jobs) == 1
    assert result.status_patched is True


@pytest.mark.unit
def test_reconcile_persists_status_and_does_not_duplicate_jobs() -> None:
    fake, raw = make_client_with_workflow()
    reconciler = WorkflowReconciler(fake)

    first = reconciler.reconcile(raw)
    assert len(first.created_jobs) == 1

    stored = fake.get_workflow("default", "reconcile-demo")
    assert stored is not None

    second = reconciler.reconcile(stored)

    assert second.created_jobs == ()
    assert len(fake.created_jobs) == 1
    assert second.workflow_status.stages["prepare"].phase.value == "Running"


@pytest.mark.unit
def test_reconcile_adopts_existing_job_after_restart() -> None:
    fake, raw = make_client_with_workflow()
    workflow = make_workflow()
    stage = workflow.spec.stages[0]
    existing_job = build_stage_job(workflow, stage, attempt=1)

    assert existing_job.metadata is not None
    assert existing_job.metadata.name is not None
    fake.jobs[("default", existing_job.metadata.name)] = existing_job

    reconciler = WorkflowReconciler(fake)
    result = reconciler.reconcile(raw)

    assert result.created_jobs == ()
    assert result.adopted_jobs == (existing_job.metadata.name,)
    assert result.workflow_status.stages["prepare"].phase.value == "Running"
    assert fake.created_jobs == []


@pytest.mark.unit
def test_reconcile_does_not_schedule_jobs_for_suspended_workflow() -> None:
    fake, raw = make_client_with_workflow()
    raw["spec"]["suspend"] = True

    reconciler = WorkflowReconciler(fake)
    result = reconciler.reconcile(raw)

    assert result.created_jobs == ()
    assert fake.created_jobs == []
    assert result.workflow_status.message == "Workflow execution suspended"


@pytest.mark.unit
def test_handle_delete_removes_workflow_jobs() -> None:
    fake, raw = make_client_with_workflow()
    workflow = make_workflow()
    job = build_stage_job(workflow, workflow.spec.stages[0])

    assert job.metadata is not None
    assert job.metadata.name is not None
    fake.jobs[("default", job.metadata.name)] = job

    reconciler = WorkflowReconciler(fake)
    deleted = reconciler.handle_delete(raw)

    assert deleted == (job.metadata.name,)
    assert fake.deleted_jobs == [job.metadata.name]
    assert fake.jobs == {}


@pytest.mark.unit
def test_handle_delete_is_idempotent() -> None:
    fake, raw = make_client_with_workflow()
    reconciler = WorkflowReconciler(fake)

    assert reconciler.handle_delete(raw) == ()
    assert reconciler.handle_delete(raw) == ()
    assert fake.deleted_jobs == []


@pytest.mark.unit
def test_child_job_event_reconciles_parent_workflow() -> None:
    fake, _raw = make_client_with_workflow()
    reconciler = WorkflowReconciler(fake)

    event = {
        "metadata": {
            "name": "some-job",
            "namespace": "default",
            "labels": {LABEL_WORKFLOW: "reconcile-demo", LABEL_STAGE: "prepare"},
        }
    }

    result = reconciler.handle_child_job_event(event)

    assert result is not None
    assert result.workflow_name == "reconcile-demo"
    assert len(result.created_jobs) == 1


@pytest.mark.unit
def test_child_job_event_without_workflow_label_is_ignored() -> None:
    fake, _ = make_client_with_workflow()
    reconciler = WorkflowReconciler(fake)

    result = reconciler.handle_child_job_event(
        {"metadata": {"name": "unrelated-job", "namespace": "default", "labels": {}}}
    )

    assert result is None
    assert fake.created_jobs == []


@pytest.mark.unit
def test_child_job_event_for_missing_parent_is_ignored() -> None:
    fake, _ = make_client_with_workflow()
    reconciler = WorkflowReconciler(fake)

    result = reconciler.handle_child_job_event(
        {
            "metadata": {
                "name": "orphan-job",
                "namespace": "default",
                "labels": {LABEL_WORKFLOW: "missing-workflow"},
            }
        }
    )

    assert result is None


@pytest.mark.unit
def test_invalid_workflow_spec_is_marked_failed() -> None:
    fake, raw = make_client_with_workflow()
    invalid = deepcopy(raw)
    invalid["spec"]["stages"] = []

    fake.workflows[("default", "reconcile-demo")] = invalid
    reconciler = WorkflowReconciler(fake)

    result = reconciler.reconcile(invalid)

    assert result.workflow_status.phase.value == "Failed"
    assert result.created_jobs == ()
    assert fake.created_jobs == []
    assert result.status_patched is True
    assert result.events[0].reason == "ValidationFailed"
