"""Unit tests for BatchWorkflow Pydantic v2 domain models."""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError

from workloadpilot.domain import (
    API_GROUP_VERSION,
    WORKFLOW_KIND,
    BatchWorkflow,
    EnvVar,
    FailurePolicy,
    PullPolicy,
    ResourceQuantities,
    ResourceRequirements,
    RetryPolicy,
    StagePhase,
    StageStatus,
    WorkflowMetadata,
    WorkflowPhase,
    WorkflowSpec,
    WorkflowStage,
    WorkflowStatus,
)


def _minimal_workflow_dict() -> dict[str, Any]:
    return {
        "apiVersion": API_GROUP_VERSION,
        "kind": WORKFLOW_KIND,
        "metadata": {"name": "sample-wf", "namespace": "default"},
        "spec": {
            "stages": [
                {"name": "step-1", "image": "python:3.12-slim"},
                {"name": "step-2", "image": "python:3.12-slim", "dependsOn": ["step-1"]},
            ]
        },
    }


@pytest.mark.unit
def test_batch_workflow_construction_defaults_and_round_trip() -> None:
    wf = BatchWorkflow.model_validate(_minimal_workflow_dict())

    assert wf.api_version == "workflows.workloadpilot.dev/v1alpha1"
    assert wf.api_version == API_GROUP_VERSION
    assert wf.kind == WORKFLOW_KIND
    assert wf.metadata.name == "sample-wf"
    assert wf.metadata.namespace == "default"
    assert wf.spec.max_parallel_stages == 4
    assert wf.spec.failure_policy == FailurePolicy.FAIL_FAST
    assert wf.spec.suspend is False
    assert wf.spec.ttl_seconds_after_finished == 3600
    assert wf.spec.stages[0].image_pull_policy == PullPolicy.IF_NOT_PRESENT
    assert wf.status is None

    k8s_dict = wf.to_k8s_dict(include_status=False)
    assert "status" not in k8s_dict
    assert k8s_dict["spec"]["maxParallelStages"] == 4
    assert k8s_dict["spec"]["stages"][1]["dependsOn"] == ["step-1"]

    json_payload = wf.model_dump_json(by_alias=True, exclude_none=True)
    reloaded = BatchWorkflow.model_validate_json(json_payload)
    assert reloaded == wf


@pytest.mark.unit
def test_snake_case_python_construction_and_status_representation() -> None:
    now = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)
    wf = BatchWorkflow(
        metadata=WorkflowMetadata(name="py-wf", namespace="ml-team", uid="uid-123", generation=2),
        spec=WorkflowSpec(
            max_parallel_stages=2,
            failure_policy=FailurePolicy.CONTINUE_INDEPENDENT,
            timeout_seconds=600,
            default_retry_policy=RetryPolicy(max_retries=2, backoff_seconds=5),
            stages=[
                WorkflowStage(
                    name="prepare",
                    image="python:3.12-slim",
                    command=["python"],
                    args=["prepare.py"],
                    env=[EnvVar(name="MODE", value="fast")],
                    resources=ResourceRequirements(
                        requests=ResourceQuantities(cpu="250m", memory="256Mi"),
                        limits=ResourceQuantities(cpu="1", memory="1Gi"),
                    ),
                    timeout_seconds=300,
                    working_dir="/app",
                )
            ],
        ),
        status=WorkflowStatus(
            phase=WorkflowPhase.RUNNING,
            observed_generation=2,
            started_at=now,
            active_stages=1,
            stages={
                "prepare": StageStatus(
                    phase=StagePhase.RUNNING,
                    attempts=1,
                    current_job_name="py-wf-prepare-1",
                    started_at=now,
                )
            },
        ),
    )

    dumped = wf.to_k8s_dict()
    assert dumped["status"]["phase"] == "Running"
    assert dumped["status"]["stages"]["prepare"]["currentJobName"] == "py-wf-prepare-1"
    assert dumped["spec"]["stages"][0]["workingDir"] == "/app"


@pytest.mark.unit
def test_metadata_ignores_k8s_server_fields_while_spec_forbids_unknown_fields() -> None:
    payload = _minimal_workflow_dict()
    payload["metadata"]["creationTimestamp"] = "2026-12-17T00:00:00Z"
    payload["metadata"]["resourceVersion"] = "42"
    wf = BatchWorkflow.model_validate(payload)
    assert wf.metadata.name == "sample-wf"

    bad_payload = _minimal_workflow_dict()
    bad_payload["spec"]["unknownField"] = True
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        BatchWorkflow.model_validate(bad_payload)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("mutator", "match"),
    [
        (lambda d: d["metadata"].pop("name"), "Field required"),
        (lambda d: d["metadata"].__setitem__("name", "Bad_Name"), "DNS-1123"),
        (lambda d: d["metadata"].__setitem__("namespace", "BAD"), "DNS-1123"),
        (lambda d: d["spec"].__setitem__("stages", []), "at least 1 item"),
        (lambda d: d["spec"].__setitem__("maxParallelStages", 0), "greater than or equal to 1"),
        (
            lambda d: d["spec"]["stages"].append({"name": "step-1", "image": "alpine"}),
            "duplicate stage name",
        ),
        (
            lambda d: d["spec"]["stages"][0].__setitem__("dependsOn", ["step-1"]),
            "must not depend on itself",
        ),
        (
            lambda d: d["spec"]["stages"][1].__setitem__("dependsOn", ["step-1", "step-1"]),
            "duplicate dependency",
        ),
        (
            lambda d: d["spec"]["stages"][1].__setitem__("dependsOn", ["ghost"]),
            "unknown stage",
        ),
        (
            lambda d: d["spec"]["stages"][0].__setitem__("image", ""),
            "must not be empty",
        ),
        (
            lambda d: d["spec"]["stages"][0].__setitem__(
                "env", [{"name": "BAD-ENV", "value": "1"}]
            ),
            "must match",
        ),
        (
            lambda d: d["spec"]["stages"][0].__setitem__(
                "env", [{"name": "DUP", "value": "1"}, {"name": "DUP", "value": "2"}]
            ),
            "duplicate env var",
        ),
        (
            lambda d: d["spec"]["stages"][0].__setitem__("workingDir", "   "),
            "must not be empty",
        ),
        (
            lambda d: (
                d["spec"].__setitem__("timeoutSeconds", 100),
                d["spec"]["stages"][0].__setitem__("timeoutSeconds", 200),
            ),
            "must not exceed workflow timeoutSeconds",
        ),
    ],
)
def test_invalid_workflows_rejected(mutator: Any, match: str) -> None:
    payload = _minimal_workflow_dict()
    mutator(payload)
    with pytest.raises(ValidationError, match=match):
        BatchWorkflow.model_validate(payload)


@pytest.mark.unit
def test_retry_and_resource_model_validation() -> None:
    with pytest.raises(ValidationError, match="max_backoff_seconds"):
        RetryPolicy(backoff_seconds=60, max_backoff_seconds=30)

    with pytest.raises(ValidationError, match="at least cpu or memory"):
        ResourceQuantities()

    with pytest.raises(ValidationError, match="at least requests or limits"):
        ResourceRequirements()

    with pytest.raises(ValidationError, match="cpu request"):
        ResourceRequirements(
            requests=ResourceQuantities(cpu="2"),
            limits=ResourceQuantities(cpu="500m"),
        )


@pytest.mark.unit
def test_status_timestamp_validation_and_yaml_errors() -> None:
    now = datetime(2026, 12, 17, 0, 10, tzinfo=UTC)
    earlier = now - timedelta(minutes=5)

    with pytest.raises(ValidationError, match="finished_at must be >= started_at"):
        WorkflowStatus(started_at=now, finished_at=earlier)

    with pytest.raises(ValidationError, match="finished_at must be >= started_at"):
        StageStatus(started_at=now, finished_at=earlier)

    with pytest.raises(ValidationError, match="attempt_started_at must be >= started_at"):
        StageStatus(started_at=now, attempt_started_at=earlier)

    with pytest.raises(ValidationError, match="attempt_finished_at must be >= attempt_started_at"):
        StageStatus(started_at=earlier, attempt_started_at=now, attempt_finished_at=earlier)

    with pytest.raises(ValidationError, match="finished_at must be >= attempt_finished_at"):
        StageStatus(
            started_at=earlier,
            attempt_started_at=earlier,
            attempt_finished_at=now,
            finished_at=earlier,
        )

    retrying_status = StageStatus(
        phase=StagePhase.RETRYING,
        attempts=1,
        started_at=earlier,
        attempt_started_at=earlier,
        attempt_finished_at=now,
        next_retry_at=now + timedelta(seconds=30),
    )
    dumped = retrying_status.model_dump(by_alias=True, exclude_none=True, mode="json")
    assert "attemptStartedAt" in dumped
    assert "attemptFinishedAt" in dumped
    assert "nextRetryAt" in dumped
    assert "finishedAt" not in dumped
    assert StageStatus.model_validate(dumped) == retrying_status

    with pytest.raises(ValueError, match="YAML root must be a mapping"):
        BatchWorkflow.from_yaml("- not-a-mapping\n")
