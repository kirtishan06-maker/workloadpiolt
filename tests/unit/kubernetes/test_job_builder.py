"""Tests for deterministic, security-hardened Kubernetes Job construction."""

from typing import Any

import pytest
from kubernetes import client
from pydantic import ValidationError

from workloadpilot.domain import (
    BatchWorkflow,
    EnvVar,
    ResourceQuantities,
    ResourceRequirements,
    WorkflowMetadata,
    WorkflowSpec,
    WorkflowStage,
)
from workloadpilot.kubernetes.job_builder import (
    ANNOTATION_WORKFLOW_UID,
    LABEL_ATTEMPT,
    LABEL_MANAGED_BY,
    LABEL_PART_OF,
    LABEL_STAGE,
    LABEL_WORKFLOW,
    JobBuilderConfig,
    JobBuildError,
    build_stage_job,
    build_stage_job_by_name,
    redact_job_for_logging,
    validate_job_spec,
)
from workloadpilot.observability.logging import REDACTED_VALUE


def make_stage(**overrides: Any) -> WorkflowStage:
    values: dict[str, Any] = {
        "name": "prepare",
        "image": "python:3.12-slim",
        "command": ["python"],
        "args": ["run.py"],
    }
    values.update(overrides)
    return WorkflowStage.model_validate(values)


def make_workflow(
    stages: list[WorkflowStage] | None = None,
    *,
    uid: str | None = None,
) -> BatchWorkflow:
    return BatchWorkflow(
        metadata=WorkflowMetadata(
            name="demo-workflow",
            namespace="default",
            uid=uid,
        ),
        spec=WorkflowSpec(
            stages=stages if stages is not None else [make_stage()],
        ),
    )


def _meta(job: client.V1Job) -> client.V1ObjectMeta:
    assert job.metadata is not None
    return job.metadata


def _job_spec(job: client.V1Job) -> client.V1JobSpec:
    assert job.spec is not None
    return job.spec


def _pod_spec(job: client.V1Job) -> client.V1PodSpec:
    spec = _job_spec(job)
    assert spec.template is not None
    assert spec.template.spec is not None
    return spec.template.spec


def _container(job: client.V1Job) -> client.V1Container:
    pod_spec = _pod_spec(job)
    assert pod_spec.containers is not None
    assert len(pod_spec.containers) >= 1
    return pod_spec.containers[0]


def test_build_stage_job_creates_valid_job() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    job = build_stage_job(
        workflow,
        stage,
        effective_stage_timeout_seconds=120,
    )
    meta = _meta(job)
    spec = _job_spec(job)

    assert job.api_version == "batch/v1"
    assert job.kind == "Job"
    assert meta.name
    assert meta.namespace == "default"
    assert spec.backoff_limit == 0
    assert spec.completions == 1
    assert spec.parallelism == 1
    assert spec.active_deadline_seconds == 120


def test_job_name_is_deterministic_for_same_attempt() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    first = build_stage_job(workflow, stage)
    second = build_stage_job(workflow, stage)

    assert _meta(first).name == _meta(second).name


def test_different_attempts_produce_different_job_names() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    first = build_stage_job(workflow, stage, attempt=1)
    second = build_stage_job(workflow, stage, attempt=2)

    assert _meta(first).name != _meta(second).name


def test_job_maps_container_command_and_arguments() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    job = build_stage_job(workflow, stage)
    container = _container(job)

    assert container.image == "python:3.12-slim"
    assert container.command == ["python"]
    assert container.args == ["run.py"]
    assert container.name == "stage"
    assert container.image_pull_policy == "IfNotPresent"


def test_job_applies_security_defaults() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    job = build_stage_job(workflow, stage)
    pod_spec = _pod_spec(job)
    container = _container(job)
    container_security = container.security_context
    pod_security = pod_spec.security_context
    assert container_security is not None
    assert container_security.capabilities is not None
    assert pod_security is not None
    assert pod_security.seccomp_profile is not None

    assert pod_spec.restart_policy == "Never"
    assert pod_spec.automount_service_account_token is False

    assert container_security.run_as_non_root is True
    assert container_security.run_as_user == 10001
    assert container_security.run_as_group == 10001
    assert container_security.allow_privilege_escalation is False
    assert container_security.read_only_root_filesystem is True
    assert container_security.capabilities.drop == ["ALL"]

    assert pod_security.run_as_non_root is True
    assert pod_security.run_as_user == 10001
    assert pod_security.run_as_group == 10001
    assert pod_security.fs_group == 10001
    assert pod_security.seccomp_profile.type == "RuntimeDefault"


def test_job_applies_default_resource_requests_and_limits() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    job = build_stage_job(workflow, stage)
    resources = _container(job).resources
    assert resources is not None

    assert resources.requests == {
        "cpu": "100m",
        "memory": "128Mi",
    }
    assert resources.limits == {
        "cpu": "500m",
        "memory": "512Mi",
    }


def test_custom_config_is_applied_to_job() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    config = JobBuilderConfig(
        service_account_name="workflow-runner",
        run_as_user=10002,
        run_as_group=10002,
        fs_group=10002,
        read_only_root_filesystem=False,
        active_deadline_seconds_cap=60,
    )

    job = build_stage_job(
        workflow,
        stage,
        effective_stage_timeout_seconds=120,
        config=config,
    )

    pod_spec = _pod_spec(job)
    container = _container(job)
    assert container.security_context is not None
    assert pod_spec.security_context is not None

    assert pod_spec.service_account_name == "workflow-runner"
    assert container.security_context.run_as_user == 10002
    assert container.security_context.run_as_group == 10002
    assert container.security_context.read_only_root_filesystem is False
    assert pod_spec.security_context.fs_group == 10002
    assert _job_spec(job).active_deadline_seconds == 60


def test_build_stage_job_rejects_invalid_attempt() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    with pytest.raises(JobBuildError, match="attempt"):
        build_stage_job(workflow, stage, attempt=0)


def test_build_stage_job_rejects_stage_not_in_workflow() -> None:
    workflow = make_workflow()
    unrelated_stage = make_stage(name="unrelated")

    with pytest.raises(JobBuildError, match="does not belong"):
        build_stage_job(workflow, unrelated_stage)


def test_build_stage_job_rejects_invalid_effective_timeout() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    with pytest.raises(JobBuildError, match="must be >= 1"):
        build_stage_job(
            workflow,
            stage,
            effective_stage_timeout_seconds=0,
        )


def test_owner_uid_is_required_when_configured() -> None:
    workflow = make_workflow()
    stage = workflow.spec.stages[0]

    config = JobBuilderConfig(require_owner_uid=True)

    with pytest.raises(JobBuildError, match=r"metadata.uid is required"):
        build_stage_job(workflow, stage, config=config)


def test_owner_reference_is_created_when_uid_exists() -> None:
    workflow = make_workflow(uid="workflow-uid-123")
    stage = workflow.spec.stages[0]

    job = build_stage_job(workflow, stage)
    meta = _meta(job)
    assert meta.owner_references is not None
    owner = meta.owner_references[0]

    assert owner.api_version == "workflows.workloadpilot.dev/v1alpha1"
    assert owner.kind == "BatchWorkflow"
    assert owner.name == "demo-workflow"
    assert owner.uid == "workflow-uid-123"
    assert owner.controller is True
    assert owner.block_owner_deletion is True


def test_build_stage_job_by_name_finds_stage() -> None:
    workflow = make_workflow()

    job = build_stage_job_by_name(
        workflow,
        "prepare",
        effective_stage_timeout_seconds=90,
    )

    assert _meta(job).namespace == "default"
    assert _job_spec(job).active_deadline_seconds == 90


def test_build_stage_job_by_name_rejects_unknown_stage() -> None:
    workflow = make_workflow()

    with pytest.raises(JobBuildError, match="not found"):
        build_stage_job_by_name(workflow, "missing-stage")


def test_job_maps_labels_annotations_env_and_redacts_secrets_for_logging() -> None:
    workflow = BatchWorkflow(
        metadata=WorkflowMetadata(
            name="etl-wf",
            namespace="batch",
            uid="uid-999",
            labels={"team": "data"},
            annotations={"owner": "eng", "bearer-note": "Bearer my-secret-jwt"},
        ),
        spec=WorkflowSpec(
            ttl_seconds_after_finished=1800,
            stages=[
                WorkflowStage(
                    name="load",
                    image="python:3.12-slim",
                    working_dir="/work",
                    env=[
                        EnvVar(name="LOG_LEVEL", value="INFO"),
                        EnvVar(name="AUTH_HEADER", value="Bearer raw-token-123"),
                    ],
                )
            ],
        ),
    )

    job = build_stage_job(workflow, workflow.spec.stages[0], attempt=2)
    meta = _meta(job)
    assert meta.labels is not None
    assert meta.annotations is not None
    assert meta.labels[LABEL_MANAGED_BY] == "workloadpilot"
    assert meta.labels[LABEL_PART_OF] == "workloadpilot"
    assert meta.labels[LABEL_WORKFLOW] == "etl-wf"
    assert meta.labels[LABEL_STAGE] == "load"
    assert meta.labels[LABEL_ATTEMPT] == "2"
    assert meta.labels["team"] == "data"
    assert meta.annotations[ANNOTATION_WORKFLOW_UID] == "uid-999"
    assert _job_spec(job).ttl_seconds_after_finished == 1800
    assert _container(job).working_dir == "/work"

    summary = redact_job_for_logging(job)
    assert summary["name"] == "etl-wf-load-2"
    assert summary["annotations"]["bearer-note"] == f"Bearer {REDACTED_VALUE}"
    env_by_name = {e["name"]: e["value"] for e in summary["containers"][0]["env"]}
    assert env_by_name["LOG_LEVEL"] == "INFO"
    assert env_by_name["AUTH_HEADER"] == f"Bearer {REDACTED_VALUE}"


def test_job_builder_rejects_plaintext_secrets_and_unsafe_inputs() -> None:
    secret_stage = make_stage(env=[EnvVar(name="API_TOKEN", value="super-secret-value")])
    wf_secret = make_workflow(stages=[secret_stage])
    with pytest.raises(JobBuildError) as exc_info:
        build_stage_job(wf_secret, secret_stage)
    assert exc_info.value.code == "PLAINTEXT_SECRET_ENV_FORBIDDEN"
    assert "super-secret-value" not in str(exc_info.value)

    # Empty sensitive env var placeholder is permitted; redact_job_for_logging redacts by key
    empty_secret_stage = make_stage(env=[EnvVar(name="API_TOKEN", value="")])
    wf_empty = make_workflow(stages=[empty_secret_stage])
    built = build_stage_job(wf_empty, empty_secret_stage)
    assert redact_job_for_logging(built)["containers"][0]["env"] == [
        {"name": "API_TOKEN", "value": REDACTED_VALUE}
    ]

    # Sensitive annotation key forbidden
    wf_bad_ann = BatchWorkflow(
        metadata=WorkflowMetadata(name="wf", annotations={"api_secret": "val"}),
        spec=WorkflowSpec(stages=[make_stage()]),
    )
    with pytest.raises(JobBuildError) as ann_exc:
        build_stage_job(wf_bad_ann, wf_bad_ann.spec.stages[0])
    assert ann_exc.value.code == "SENSITIVE_ANNOTATION_FORBIDDEN"

    # Relative working_dir and blank command rejected
    bad_dir_stage = make_stage(working_dir="relative/dir")
    with pytest.raises(JobBuildError, match="absolute POSIX path"):
        build_stage_job(make_workflow(stages=[bad_dir_stage]), bad_dir_stage)

    bad_cmd_stage = make_stage(command=["   "])
    with pytest.raises(JobBuildError, match="must not be empty"):
        build_stage_job(make_workflow(stages=[bad_cmd_stage]), bad_cmd_stage)


def test_partial_resource_requests_and_limits_merge_safely() -> None:
    limits_only = make_stage(
        resources=ResourceRequirements(limits=ResourceQuantities(cpu="50m", memory="64Mi"))
    )
    job_lim = build_stage_job(make_workflow(stages=[limits_only]), limits_only)
    res_lim = _container(job_lim).resources
    assert res_lim is not None
    assert res_lim.requests == {"cpu": "50m", "memory": "64Mi"}
    assert res_lim.limits == {"cpu": "50m", "memory": "64Mi"}

    requests_only = make_stage(
        resources=ResourceRequirements(requests=ResourceQuantities(cpu="2", memory="1Gi"))
    )
    job_req = build_stage_job(make_workflow(stages=[requests_only]), requests_only)
    res_req = _container(job_req).resources
    assert res_req is not None
    assert res_req.requests == {"cpu": "2", "memory": "1Gi"}
    assert res_req.limits == {"cpu": "2000m", "memory": "1Gi"}


def test_job_builder_config_and_validate_job_spec_security_checks() -> None:
    with pytest.raises(ValidationError, match="seccomp_profile_type"):
        JobBuilderConfig(seccomp_profile_type="Unconfined")

    with pytest.raises(ValidationError, match="service_account_name"):
        JobBuilderConfig(service_account_name="Invalid_SA")

    with pytest.raises(ValidationError, match="cpu request"):
        JobBuilderConfig(default_requests_cpu="2", default_limits_cpu="500m")

    base = build_stage_job(make_workflow(), make_stage())
    validate_job_spec(base)

    # Non-zero backoff_limit rejected
    bad_backoff = build_stage_job(make_workflow(), make_stage())
    _job_spec(bad_backoff).backoff_limit = 2
    with pytest.raises(JobBuildError, match="backoff_limit"):
        validate_job_spec(bad_backoff)

    # Bad completions / parallelism / active_deadline_seconds rejected
    bad_comp = build_stage_job(make_workflow(), make_stage())
    _job_spec(bad_comp).completions = 2
    with pytest.raises(JobBuildError, match="completions and parallelism"):
        validate_job_spec(bad_comp)

    bad_deadline = build_stage_job(make_workflow(), make_stage())
    _job_spec(bad_deadline).active_deadline_seconds = 0
    with pytest.raises(JobBuildError, match="active_deadline_seconds"):
        validate_job_spec(bad_deadline)

    # Wrong restart policy / automount / root user / root group / missing resources
    bad_restart = build_stage_job(make_workflow(), make_stage())
    _pod_spec(bad_restart).restart_policy = "Always"
    with pytest.raises(JobBuildError, match="restart_policy"):
        validate_job_spec(bad_restart)

    bad_root = build_stage_job(make_workflow(), make_stage())
    pod_sc = _pod_spec(bad_root).security_context
    assert pod_sc is not None
    pod_sc.run_as_user = 0
    with pytest.raises(JobBuildError, match="run_as_user"):
        validate_job_spec(bad_root)

    bad_group = build_stage_job(make_workflow(), make_stage())
    pod_sc_g = _pod_spec(bad_group).security_context
    assert pod_sc_g is not None
    pod_sc_g.fs_group = 0
    with pytest.raises(JobBuildError, match="run_as_group and fs_group"):
        validate_job_spec(bad_group)

    bad_seccomp = build_stage_job(make_workflow(), make_stage())
    pod_sc_s = _pod_spec(bad_seccomp).security_context
    assert pod_sc_s is not None
    pod_sc_s.seccomp_profile = client.V1SeccompProfile(type="Unconfined")
    with pytest.raises(JobBuildError, match="seccomp_profile"):
        validate_job_spec(bad_seccomp)

    bad_priv = build_stage_job(make_workflow(), make_stage())
    c_sc_p = _container(bad_priv).security_context
    assert c_sc_p is not None
    c_sc_p.privileged = True
    with pytest.raises(JobBuildError, match="privileged"):
        validate_job_spec(bad_priv)

    bad_container_uid = build_stage_job(make_workflow(), make_stage())
    c_sc_u = _container(bad_container_uid).security_context
    assert c_sc_u is not None
    c_sc_u.run_as_user = 0
    with pytest.raises(JobBuildError, match="run_as_user and run_as_group"):
        validate_job_spec(bad_container_uid)

    bad_caps = build_stage_job(make_workflow(), make_stage())
    c_sc_c = _container(bad_caps).security_context
    assert c_sc_c is not None
    c_sc_c.capabilities = client.V1Capabilities(drop=[])
    with pytest.raises(JobBuildError, match="drop ALL"):
        validate_job_spec(bad_caps)

    bad_res = build_stage_job(make_workflow(), make_stage())
    _container(bad_res).resources = client.V1ResourceRequirements()
    with pytest.raises(JobBuildError, match="resource requests and limits"):
        validate_job_spec(bad_res)

    bad_sa = build_stage_job(make_workflow(), make_stage())
    _pod_spec(bad_sa).automount_service_account_token = True
    with pytest.raises(JobBuildError, match="automount_service_account_token"):
        validate_job_spec(bad_sa)
