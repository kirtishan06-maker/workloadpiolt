"""Unit tests for M09 workload, Job, workflow, and RBAC security policy auditing."""

from __future__ import annotations

import pytest
from kubernetes import client

from workloadpilot.domain import API_GROUP_VERSION, WORKFLOW_KIND, BatchWorkflow
from workloadpilot.kubernetes import (
    JobBuilderConfig,
    SecurityPolicyError,
    WorkloadSecurityPolicy,
    assert_job_secure,
    audit_job_security,
    audit_rbac_rules,
    audit_workflow_security,
    build_stage_job,
)


def _sample_workflow(
    *,
    image: str = "ghcr.io/example/worker:1.2.3",
    env: list[dict[str, str]] | None = None,
) -> BatchWorkflow:
    return BatchWorkflow.model_validate(
        {
            "apiVersion": API_GROUP_VERSION,
            "kind": WORKFLOW_KIND,
            "metadata": {"name": "sec-wf", "namespace": "default", "uid": "uid-sec"},
            "spec": {
                "stages": [
                    {
                        "name": "run",
                        "image": image,
                        "env": env or [],
                    }
                ]
            },
        }
    )


def test_job_built_by_m06_passes_default_security_audit() -> None:
    wf = _sample_workflow()
    job = build_stage_job(wf, wf.spec.stages[0], attempt=1, config=JobBuilderConfig())
    result = assert_job_secure(job)
    assert result.allowed is True
    assert result.errors == ()


def test_audit_job_security_rejects_unsafe_pod_and_container_settings() -> None:
    unsafe_job = client.V1Job(
        metadata=client.V1ObjectMeta(name="unsafe-job", namespace="default"),
        spec=client.V1JobSpec(
            template=client.V1PodTemplateSpec(
                spec=client.V1PodSpec(
                    restart_policy="Never",
                    host_network=True,
                    host_pid=True,
                    host_ipc=True,
                    automount_service_account_token=True,
                    volumes=[
                        client.V1Volume(
                            name="host-vol",
                            host_path=client.V1HostPathVolumeSource(path="/etc"),
                        )
                    ],
                    security_context=client.V1PodSecurityContext(
                        run_as_non_root=False,
                        run_as_user=0,
                    ),
                    containers=[
                        client.V1Container(
                            name="stage",
                            image="docker.io/library/python:latest",
                            ports=[client.V1ContainerPort(container_port=8080, host_port=8080)],
                            env=[client.V1EnvVar(name="API_SECRET", value="super-secret")],
                            security_context=client.V1SecurityContext(
                                privileged=True,
                                allow_privilege_escalation=True,
                                read_only_root_filesystem=False,
                                run_as_user=0,
                            ),
                        )
                    ],
                )
            )
        ),
    )
    policy = WorkloadSecurityPolicy(
        reject_latest_image_tag=True,
        allowed_image_registries=("ghcr.io",),
    )
    result = audit_job_security(unsafe_job, policy=policy)
    assert result.allowed is False
    codes = {v.code for v in result.errors}
    assert {
        "HOST_NETWORK_FORBIDDEN",
        "HOST_PID_FORBIDDEN",
        "HOST_IPC_FORBIDDEN",
        "SA_TOKEN_AUTOMOUNT_ENABLED",
        "HOST_PATH_FORBIDDEN",
        "POD_NON_ROOT_REQUIRED",
        "ROOT_USER_FORBIDDEN",
        "SECCOMP_PROFILE_INVALID",
        "PRIVILEGED_CONTAINER_FORBIDDEN",
        "PRIVILEGE_ESCALATION_ALLOWED",
        "CONTAINER_ROOT_USER_FORBIDDEN",
        "WRITABLE_ROOT_FS",
        "MISSING_DROPPED_CAPABILITY",
        "HOST_PORT_FORBIDDEN",
        "PLAINTEXT_SECRET_ENV",
        "MISSING_RESOURCE_LIMITS",
        "DISALLOWED_IMAGE_REGISTRY",
        "LATEST_IMAGE_TAG",
    }.issubset(codes)

    with pytest.raises(SecurityPolicyError) as exc_info:
        assert_job_secure(unsafe_job, policy=policy)
    assert exc_info.value.code == "SECURITY_POLICY"


def test_audit_workflow_security_checks_registry_tags_secrets_and_limits() -> None:
    wf = _sample_workflow(
        image="docker.io/library/alpine:latest",
        env=[{"name": "DB_PASSWORD", "value": "hunter2"}],
    )
    policy = WorkloadSecurityPolicy(
        allowed_image_registries=("ghcr.io",),
        reject_latest_image_tag=True,
    )
    result = audit_workflow_security(wf, policy=policy)
    assert result.allowed is False
    codes = {v.code for v in result.errors}
    assert codes == {"DISALLOWED_IMAGE_REGISTRY", "LATEST_IMAGE_TAG", "PLAINTEXT_SECRET_ENV"}


def test_audit_rbac_rules_detects_wildcards_secrets_and_escalation() -> None:
    bad_rules = [
        {"apiGroups": ["*"], "resources": ["secrets", "pods/exec"], "verbs": ["*", "escalate"]}
    ]
    result = audit_rbac_rules(bad_rules)
    assert result.allowed is False
    codes = {v.code for v in result.errors}
    assert codes == {
        "RBAC_WILDCARD_APIGROUP",
        "RBAC_SENSITIVE_RESOURCE",
        "RBAC_SENSITIVE_VERB",
    }

    good_rules = [
        {"apiGroups": ["batch"], "resources": ["jobs"], "verbs": ["get", "list", "watch", "create"]}
    ]
    assert audit_rbac_rules(good_rules).allowed is True
