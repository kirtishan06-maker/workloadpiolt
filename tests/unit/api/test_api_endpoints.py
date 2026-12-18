"""Integration-style unit tests for M10 FastAPI REST endpoints backed by fake Kubernetes."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from fastapi.testclient import TestClient
from kubernetes import client

from workloadpilot.api import AuthConfig, Principal, Role, TokenRecord, create_app
from workloadpilot.kubernetes import (
    LABEL_ATTEMPT,
    LABEL_MANAGED_BY,
    LABEL_STAGE,
    LABEL_WORKFLOW,
    KubernetesConflictError,
    WorkloadSecurityPolicy,
)


class _FakeControlCluster:
    def __init__(self) -> None:
        self.workflows: dict[tuple[str, str], dict[str, Any]] = {}
        self.jobs: dict[tuple[str, str], client.V1Job] = {}
        self.events: dict[tuple[str, str], list[dict[str, Any]]] = {}

    def create_job(self, namespace: str, job: client.V1Job) -> client.V1Job:
        assert job.metadata and job.metadata.name
        self.jobs[(namespace, job.metadata.name)] = job
        return job

    def get_job(self, namespace: str, name: str) -> client.V1Job | None:
        return self.jobs.get((namespace, name))

    def list_workflow_jobs(
        self, namespace: str, workflow_name: str, *, stage_name: str | None = None
    ) -> list[client.V1Job]:
        result: list[client.V1Job] = []
        for (ns, _), job in self.jobs.items():
            if ns != namespace or not job.metadata or not job.metadata.labels:
                continue
            if job.metadata.labels.get(LABEL_WORKFLOW) != workflow_name:
                continue
            if stage_name and job.metadata.labels.get(LABEL_STAGE) != stage_name:
                continue
            result.append(job)
        return result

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

    def create_workflow(self, namespace: str, workflow_body: Mapping[str, Any]) -> dict[str, Any]:
        name = str(workflow_body["metadata"]["name"])
        key = (namespace, name)
        if key in self.workflows:
            raise KubernetesConflictError(f"BatchWorkflow '{namespace}/{name}' already exists")
        stored = copy.deepcopy(dict(workflow_body))
        stored["metadata"].setdefault("creationTimestamp", "2026-12-18T12:00:00Z")
        stored["metadata"].setdefault("uid", f"uid-{name}")
        stored["metadata"].setdefault("generation", 1)
        self.workflows[key] = stored
        return copy.deepcopy(stored)

    def delete_workflow(self, namespace: str, name: str) -> bool:
        return self.workflows.pop((namespace, name), None) is not None

    def patch_workflow_spec(
        self, namespace: str, name: str, spec_patch: Mapping[str, Any]
    ) -> dict[str, Any]:
        wf = self.workflows[(namespace, name)]
        wf["spec"].update(dict(spec_patch))
        return copy.deepcopy(wf)

    def patch_workflow_annotations(
        self, namespace: str, name: str, annotations: Mapping[str, str]
    ) -> dict[str, Any]:
        wf = self.workflows[(namespace, name)]
        wf["metadata"].setdefault("annotations", {}).update(dict(annotations))
        return copy.deepcopy(wf)

    def list_workflow_events(self, namespace: str, workflow_name: str) -> list[dict[str, Any]]:
        return copy.deepcopy(self.events.get((namespace, workflow_name), []))


def _make_client() -> tuple[TestClient, _FakeControlCluster]:
    cluster = _FakeControlCluster()
    app = create_app(
        k8s_client=cluster,
        auth_config=AuthConfig(
            enabled=True,
            allow_anonymous_read=False,
            tokens=(
                TokenRecord(
                    token="admin-tok",
                    principal=Principal(
                        subject="admin",
                        roles=frozenset({Role.ADMIN}),
                        namespaces=frozenset({"*"}),
                    ),
                ),
            ),
        ),
        security_policy=WorkloadSecurityPolicy(reject_latest_image_tag=True),
    )
    return TestClient(app), cluster


def test_health_ready_and_metrics_endpoints() -> None:
    api, _ = _make_client()
    assert api.get("/healthz").status_code == 200
    ready = api.get("/readyz")
    assert ready.status_code == 200
    assert ready.json()["kubernetes_reachable"] is True

    metrics = api.get("/metrics", headers={"Authorization": "Bearer admin-tok"})
    assert metrics.status_code == 200
    assert "workloadpilot_api_requests_total" in metrics.text


def test_workflow_crud_dag_stages_attempts_events_and_lifecycle() -> None:
    api, cluster = _make_client()
    headers = {"Authorization": "Bearer admin-tok"}
    payload = {
        "metadata": {"name": "etl-job", "namespace": "default"},
        "spec": {
            "stages": [
                {"name": "extract", "image": "ghcr.io/example/extract:1.0.0"},
                {
                    "name": "load",
                    "image": "ghcr.io/example/load:1.0.0",
                    "dependsOn": ["extract"],
                },
            ]
        },
    }

    created = api.post("/api/v1/workflows", json=payload, headers=headers)
    assert created.status_code == 201
    assert created.json()["execution_levels"] == [["extract"], ["load"]]

    # Duplicate create -> 409 Conflict
    dup = api.post("/api/v1/workflows", json=payload, headers=headers)
    assert dup.status_code == 409

    # Attach real Job + Event to verify attempts & sanitized events
    cluster.create_job(
        "default",
        client.V1Job(
            metadata=client.V1ObjectMeta(
                name="etl-job-extract-a1",
                namespace="default",
                labels={
                    LABEL_MANAGED_BY: "workloadpilot",
                    LABEL_WORKFLOW: "etl-job",
                    LABEL_STAGE: "extract",
                    LABEL_ATTEMPT: "1",
                },
            ),
            status=client.V1JobStatus(
                succeeded=1,
                start_time=datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC),
                completion_time=datetime(2026, 12, 18, 12, 0, 30, tzinfo=UTC),
            ),
        ),
    )
    cluster.events[("default", "etl-job")] = [
        {
            "type": "Normal",
            "reason": "JobScheduled",
            "message": "Scheduled with token=should_not_leak",
            "count": 1,
            "timestamp": "2026-12-18T12:00:05Z",
            "source": "workloadpilot-operator",
        }
    ]

    listing = api.get("/api/v1/workflows?page=1&page_size=10", headers=headers)
    assert listing.status_code == 200
    assert listing.json()["total"] == 1

    overview = api.get("/api/v1/overview", headers=headers)
    assert overview.status_code == 200
    assert overview.json()["total_workflows"] == 1

    dag = api.get("/api/v1/workflows/default/etl-job/dag", headers=headers)
    assert dag.status_code == 200
    assert dag.json()["topological_order"] == ["extract", "load"]

    stages = api.get("/api/v1/workflows/default/etl-job/stages", headers=headers)
    assert stages.status_code == 200
    assert len(stages.json()["items"]) == 2

    attempts = api.get("/api/v1/workflows/default/etl-job/attempts", headers=headers)
    assert attempts.status_code == 200
    assert attempts.json()["items"][0]["duration_seconds"] == 30.0

    events = api.get("/api/v1/workflows/default/etl-job/events", headers=headers)
    assert events.status_code == 200
    assert "should_not_leak" not in events.json()["items"][0]["message"]

    # Explainable scheduler & failure replay timeline
    explanations = api.get("/api/v1/workflows/default/etl-job/explanations", headers=headers)
    assert explanations.status_code == 200
    reason_map = {d["stage_name"]: d["reason_code"] for d in explanations.json()["decisions"]}
    assert "extract" in reason_map and "load" in reason_map

    timeline = api.get("/api/v1/workflows/default/etl-job/timeline", headers=headers)
    assert timeline.status_code == 200
    assert any(e["kind"] == "attempt_succeeded" for e in timeline.json()["entries"])

    # Human approval & rejection annotations
    approved = api.post("/api/v1/workflows/default/etl-job/stages/load/approve", headers=headers)
    assert approved.status_code == 200
    assert approved.json()["action"] == "approve"
    wf_after_approve = cluster.get_workflow("default", "etl-job") or {}
    assert (
        wf_after_approve["metadata"]["annotations"]["workflows.workloadpilot.dev/approved-stages"]
        == "load"
    )

    rejected = api.post("/api/v1/workflows/default/etl-job/stages/load/reject", headers=headers)
    assert rejected.status_code == 200
    assert rejected.json()["action"] == "reject"
    wf_after_reject = cluster.get_workflow("default", "etl-job") or {}
    assert (
        wf_after_reject["metadata"]["annotations"]["workflows.workloadpilot.dev/rejected-stages"]
        == "load"
    )
    assert (
        wf_after_reject["metadata"]["annotations"]["workflows.workloadpilot.dev/approved-stages"]
        == ""
    )

    # Suspend & Resume
    assert api.post("/api/v1/workflows/default/etl-job/suspend", headers=headers).status_code == 200
    assert api.get("/api/v1/workflows/default/etl-job", headers=headers).json()["spec"]["suspend"]
    assert api.post("/api/v1/workflows/default/etl-job/resume", headers=headers).status_code == 200

    # Delete & 404 after delete
    assert api.delete("/api/v1/workflows/default/etl-job", headers=headers).status_code == 200
    assert api.get("/api/v1/workflows/default/etl-job", headers=headers).status_code == 404


def test_create_rejects_security_policy_violation_with_422() -> None:
    api, _ = _make_client()
    bad_payload = {
        "metadata": {"name": "bad-wf", "namespace": "default"},
        "spec": {
            "stages": [
                {
                    "name": "run",
                    "image": "python:latest",
                    "env": [{"name": "API_SECRET", "value": "plain"}],
                }
            ]
        },
    }
    resp = api.post(
        "/api/v1/workflows",
        json=bad_payload,
        headers={"Authorization": "Bearer admin-tok"},
    )
    assert resp.status_code == 422
    assert resp.json()["code"] == "SECURITY_POLICY_REJECTED"
