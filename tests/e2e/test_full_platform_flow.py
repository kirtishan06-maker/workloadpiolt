"""End-to-end flow test: FastAPI, Reconciler, DAG, Retries, Approval, and Replay Timeline."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi.testclient import TestClient
from kubernetes import client

from workloadpilot.api import AuthConfig, Principal, Role, TokenRecord, create_app
from workloadpilot.domain import (
    ClusterResourceBudget,
    StagePhase,
    WorkflowPhase,
    evaluate_resource_admission,
)
from workloadpilot.kubernetes import (
    LABEL_STAGE,
    LABEL_WORKFLOW,
    KubernetesConflictError,
    WorkloadSecurityPolicy,
)
from workloadpilot.operator.reconciler import WorkflowReconciler


class _InMemoryPlatformCluster:
    """In-memory Kubernetes backing shared by FastAPI and WorkflowReconciler."""

    def __init__(self) -> None:
        self.workflows: dict[tuple[str, str], dict[str, Any]] = {}
        self.jobs: dict[tuple[str, str], client.V1Job] = {}
        self.events: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self.rv = 1

    def create_job(self, namespace: str, job: client.V1Job) -> client.V1Job:
        assert job.metadata and job.metadata.name
        key = (namespace, job.metadata.name)
        if key in self.jobs:
            raise KubernetesConflictError(f"Job {job.metadata.name} already exists")
        self.jobs[key] = copy.deepcopy(job)
        return copy.deepcopy(job)

    def get_job(self, namespace: str, name: str) -> client.V1Job | None:
        job = self.jobs.get((namespace, name))
        return copy.deepcopy(job) if job is not None else None

    def list_workflow_jobs(
        self, namespace: str, workflow_name: str, *, stage_name: str | None = None
    ) -> list[client.V1Job]:
        out: list[client.V1Job] = []
        for (ns, _), job in self.jobs.items():
            if ns != namespace or not job.metadata or not job.metadata.labels:
                continue
            if job.metadata.labels.get(LABEL_WORKFLOW) != workflow_name:
                continue
            if stage_name and job.metadata.labels.get(LABEL_STAGE) != stage_name:
                continue
            out.append(copy.deepcopy(job))
        return out

    def delete_job(
        self, namespace: str, name: str, *, propagation_policy: str = "Background"
    ) -> bool:
        _ = propagation_policy
        return self.jobs.pop((namespace, name), None) is not None

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None:
        wf = self.workflows.get((namespace, name))
        return copy.deepcopy(wf) if wf is not None else None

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
        self.rv += 1
        wf["metadata"]["resourceVersion"] = str(self.rv)
        return copy.deepcopy(wf)

    def list_job_pods(self, namespace: str, job_name: str) -> list[client.V1Pod]:
        _ = (namespace, job_name)
        return []

    def create_workflow(self, namespace: str, workflow_body: Mapping[str, Any]) -> dict[str, Any]:
        name = str(workflow_body["metadata"]["name"])
        key = (namespace, name)
        if key in self.workflows:
            raise KubernetesConflictError(f"BatchWorkflow '{namespace}/{name}' already exists")
        stored = copy.deepcopy(dict(workflow_body))
        stored["metadata"].setdefault("creationTimestamp", "2026-12-19T00:00:00Z")
        stored["metadata"].setdefault("uid", f"uid-{name}")
        stored["metadata"].setdefault("generation", 1)
        self.rv += 1
        stored["metadata"]["resourceVersion"] = str(self.rv)
        self.workflows[key] = stored
        return copy.deepcopy(stored)

    def delete_workflow(self, namespace: str, name: str) -> bool:
        return self.workflows.pop((namespace, name), None) is not None

    def patch_workflow_spec(
        self, namespace: str, name: str, spec_patch: Mapping[str, Any]
    ) -> dict[str, Any]:
        wf = self.workflows[(namespace, name)]
        wf["spec"].update(dict(spec_patch))
        self.rv += 1
        wf["metadata"]["resourceVersion"] = str(self.rv)
        return copy.deepcopy(wf)

    def patch_workflow_annotations(
        self, namespace: str, name: str, annotations: Mapping[str, str]
    ) -> dict[str, Any]:
        wf = self.workflows[(namespace, name)]
        wf["metadata"].setdefault("annotations", {}).update(dict(annotations))
        self.rv += 1
        wf["metadata"]["resourceVersion"] = str(self.rv)
        return copy.deepcopy(wf)

    def list_workflow_events(self, namespace: str, workflow_name: str) -> list[dict[str, Any]]:
        return copy.deepcopy(self.events.get((namespace, workflow_name), []))


def test_full_api_operator_dag_retry_approval_and_replay_flow() -> None:
    cluster = _InMemoryPlatformCluster()
    now = datetime(2026, 12, 19, 2, 0, 0, tzinfo=UTC)

    app = create_app(
        k8s_client=cluster,
        auth_config=AuthConfig(
            enabled=True,
            allow_anonymous_read=False,
            tokens=(
                TokenRecord(
                    token="op-token",
                    principal=Principal(
                        subject="operator-user",
                        roles=frozenset({Role.ADMIN}),
                        namespaces=frozenset({"*"}),
                    ),
                ),
            ),
        ),
        security_policy=WorkloadSecurityPolicy(reject_latest_image_tag=True),
    )
    api = TestClient(app)
    headers = {"Authorization": "Bearer op-token"}

    def clock() -> datetime:
        return now

    reconciler = WorkflowReconciler(cluster, clock=clock, rng=lambda: 0.0)

    # 1. Create workflow via FastAPI
    payload = {
        "metadata": {"name": "e2e-pipe", "namespace": "default"},
        "spec": {
            "maxParallelStages": 2,
            "stages": [
                {
                    "name": "extract",
                    "image": "ghcr.io/example/extract:1.0.0",
                    "retryPolicy": {
                        "maxRetries": 1,
                        "backoffSeconds": 5,
                        "maxBackoffSeconds": 10,
                        "jitter": False,
                    },
                },
                {
                    "name": "deploy",
                    "image": "ghcr.io/example/deploy:1.0.0",
                    "dependsOn": ["extract"],
                    "requiresApproval": True,
                },
            ],
        },
    }
    created = api.post("/api/v1/workflows", json=payload, headers=headers)
    assert created.status_code == 201

    # 2. Check resource-aware admission against ample budget
    from workloadpilot.kubernetes import parse_batch_workflow

    parsed_wf = parse_batch_workflow(cluster.get_workflow("default", "e2e-pipe") or {})
    admission = evaluate_resource_admission(
        parsed_wf,
        ClusterResourceBudget(max_cpu_millicores=2000, max_memory_bytes=2 * 1024**3),
    )
    assert admission.admitted is True

    # 3. First reconcile schedules extract attempt 1
    r1 = reconciler.reconcile(cluster.get_workflow("default", "e2e-pipe") or {})
    assert len(r1.created_jobs) == 1
    extract_job_1 = r1.created_jobs[0]

    # 4. Simulate attempt 1 failure -> Retrying with backoff
    cluster.jobs[("default", extract_job_1)].status = client.V1JobStatus(
        failed=1,
        start_time=now,
        completion_time=now + timedelta(seconds=10),
    )
    now += timedelta(seconds=10)
    r2 = reconciler.reconcile(cluster.get_workflow("default", "e2e-pipe") or {})
    assert r2.workflow_status.stages["extract"].phase == StagePhase.RETRYING

    # 5. Advance past backoff -> schedules extract attempt 2
    now += timedelta(seconds=10)
    r3 = reconciler.reconcile(cluster.get_workflow("default", "e2e-pipe") or {})
    assert len(r3.created_jobs) == 1
    extract_job_2 = r3.created_jobs[0]
    assert extract_job_2 != extract_job_1

    # 6. Succeed attempt 2 -> deploy pauses at human approval gate
    cluster.jobs[("default", extract_job_2)].status = client.V1JobStatus(
        succeeded=1,
        start_time=now,
        completion_time=now + timedelta(seconds=15),
    )
    now += timedelta(seconds=15)
    r4 = reconciler.reconcile(cluster.get_workflow("default", "e2e-pipe") or {})
    assert r4.workflow_status.stages["extract"].phase == StagePhase.SUCCEEDED
    assert r4.workflow_status.stages["deploy"].phase == StagePhase.WAITING_APPROVAL

    # 7. Verify explainable scheduler reports WAITING_APPROVAL via FastAPI
    exp = api.get("/api/v1/workflows/default/e2e-pipe/explanations", headers=headers)
    assert exp.status_code == 200
    exp_map = {d["stage_name"]: d["reason_code"] for d in exp.json()["decisions"]}
    assert exp_map["extract"] == "SUCCEEDED"
    assert exp_map["deploy"] == "WAITING_APPROVAL"

    # 8. Approve deploy via FastAPI -> reconciler schedules deploy Job
    approve = api.post("/api/v1/workflows/default/e2e-pipe/stages/deploy/approve", headers=headers)
    assert approve.status_code == 200
    r5 = reconciler.reconcile(cluster.get_workflow("default", "e2e-pipe") or {})
    assert len(r5.created_jobs) == 1
    deploy_job = r5.created_jobs[0]

    # 9. Succeed deploy -> workflow Succeeded
    cluster.jobs[("default", deploy_job)].status = client.V1JobStatus(
        succeeded=1,
        start_time=now,
        completion_time=now + timedelta(seconds=5),
    )
    now += timedelta(seconds=5)
    r6 = reconciler.reconcile(cluster.get_workflow("default", "e2e-pipe") or {})
    assert r6.workflow_status.phase == WorkflowPhase.SUCCEEDED

    # 10. Failure Replay Timeline contains failed attempt 1, succeeded attempt 2, and deploy
    timeline = api.get("/api/v1/workflows/default/e2e-pipe/timeline", headers=headers)
    assert timeline.status_code == 200
    kinds = [e["kind"] for e in timeline.json()["entries"]]
    assert "attempt_failed" in kinds
    assert kinds.count("attempt_succeeded") == 2
