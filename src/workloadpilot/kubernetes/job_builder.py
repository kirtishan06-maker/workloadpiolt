"""Deterministic, security-hardened Kubernetes Job builder for BatchWorkflow stages."""

from __future__ import annotations

from typing import Any

from kubernetes import client
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from workloadpilot.domain import (
    API_GROUP,
    API_GROUP_VERSION,
    WORKFLOW_KIND,
    BatchWorkflow,
    DomainValidationError,
    WorkflowStage,
    format_job_name,
    parse_cpu_millicores,
    parse_memory_bytes,
    resolve_effective_stage_timeout,
    resolve_effective_ttl_seconds,
    validate_dns_label,
    validate_dns_subdomain,
    validate_image_reference,
    validate_k8s_annotation_key,
    validate_k8s_label_key,
    validate_k8s_label_value,
    validate_resource_bounds,
)
from workloadpilot.observability.logging import REDACTED_VALUE, is_sensitive_key, sanitize_message

LABEL_MANAGED_BY = "app.kubernetes.io/managed-by"
LABEL_PART_OF = "app.kubernetes.io/part-of"
LABEL_WORKFLOW = f"{API_GROUP}/workflow"
LABEL_STAGE = f"{API_GROUP}/stage"
LABEL_ATTEMPT = f"{API_GROUP}/attempt"
ANNOTATION_WORKFLOW_UID = f"{API_GROUP}/workflow-uid"


class JobBuildError(DomainValidationError):
    """Raised when a workflow stage cannot be translated into a safe Kubernetes Job."""

    def __init__(self, message: str, *, code: str = "JOB_BUILD_ERROR") -> None:
        super().__init__(message, code=code)


class JobBuilderConfig(BaseModel):
    """Security and resource defaults applied when building Kubernetes Jobs."""

    model_config = ConfigDict(frozen=True)

    service_account_name: str | None = Field(default=None)
    automount_service_account_token: bool = Field(default=False)
    run_as_user: int = Field(default=10001, ge=1, le=65534)
    run_as_group: int = Field(default=10001, ge=1, le=65534)
    fs_group: int = Field(default=10001, ge=1, le=65534)
    read_only_root_filesystem: bool = Field(default=True)
    seccomp_profile_type: str = Field(default="RuntimeDefault")
    default_requests_cpu: str = Field(default="100m")
    default_requests_memory: str = Field(default="128Mi")
    default_limits_cpu: str = Field(default="500m")
    default_limits_memory: str = Field(default="512Mi")
    active_deadline_seconds_cap: int | None = Field(default=None, ge=1, le=604800)
    require_owner_uid: bool = Field(default=False)
    reject_plaintext_secret_env: bool = Field(default=True)

    @field_validator("seccomp_profile_type")
    @classmethod
    def _validate_seccomp_profile(cls, value: str) -> str:
        if value not in {"RuntimeDefault", "Localhost"}:
            raise JobBuildError(
                f"seccomp_profile_type '{value}' must be 'RuntimeDefault' or 'Localhost'",
                code="UNSAFE_SECURITY_CONTEXT",
            )
        return value

    @field_validator("service_account_name")
    @classmethod
    def _validate_sa(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_dns_subdomain(value, field_name="service_account_name")

    @field_validator("default_requests_cpu", "default_limits_cpu")
    @classmethod
    def _validate_cpu_qty(cls, value: str) -> str:
        parse_cpu_millicores(value)
        return value.strip()

    @field_validator("default_requests_memory", "default_limits_memory")
    @classmethod
    def _validate_mem_qty(cls, value: str) -> str:
        parse_memory_bytes(value)
        return value.strip()

    @model_validator(mode="after")
    def _validate_default_bounds(self) -> JobBuilderConfig:
        validate_resource_bounds(
            requests_cpu=self.default_requests_cpu,
            requests_memory=self.default_requests_memory,
            limits_cpu=self.default_limits_cpu,
            limits_memory=self.default_limits_memory,
        )
        return self


def _build_labels(
    workflow: BatchWorkflow,
    stage: WorkflowStage,
    attempt: int,
    job_name: str,
) -> dict[str, str]:
    labels: dict[str, str] = {}
    for key, val in workflow.metadata.labels.items():
        validate_k8s_label_key(key)
        validate_k8s_label_value(val)
        labels[key] = val

    managed = {
        LABEL_MANAGED_BY: "workloadpilot",
        LABEL_PART_OF: "workloadpilot",
        LABEL_WORKFLOW: validate_k8s_label_value(workflow.metadata.name),
        LABEL_STAGE: validate_k8s_label_value(stage.name),
        LABEL_ATTEMPT: str(attempt),
    }
    labels.update(managed)
    # Verify deterministic Job name stays safe as a Kubernetes label value too
    validate_k8s_label_value(job_name)
    return labels


def _build_annotations(workflow: BatchWorkflow) -> dict[str, str]:
    annotations: dict[str, str] = {}
    for key, val in workflow.metadata.annotations.items():
        validate_k8s_annotation_key(key)
        if is_sensitive_key(key):
            raise JobBuildError(
                f"annotation key '{key}' is sensitive and must not be propagated to stage Jobs",
                code="SENSITIVE_ANNOTATION_FORBIDDEN",
            )
        annotations[key] = val
    if workflow.metadata.uid:
        annotations[ANNOTATION_WORKFLOW_UID] = workflow.metadata.uid
    return annotations


def _build_resources(
    stage: WorkflowStage,
    config: JobBuilderConfig,
) -> client.V1ResourceRequirements:
    req_cpu = (
        stage.resources.requests.cpu
        if stage.resources and stage.resources.requests and stage.resources.requests.cpu
        else None
    )
    req_mem = (
        stage.resources.requests.memory
        if stage.resources and stage.resources.requests and stage.resources.requests.memory
        else None
    )
    lim_cpu = (
        stage.resources.limits.cpu
        if stage.resources and stage.resources.limits and stage.resources.limits.cpu
        else None
    )
    lim_mem = (
        stage.resources.limits.memory
        if stage.resources and stage.resources.limits and stage.resources.limits.memory
        else None
    )

    if req_cpu is None and lim_cpu is None:
        req_cpu = config.default_requests_cpu
        lim_cpu = config.default_limits_cpu
    elif req_cpu is None:
        lim_m = parse_cpu_millicores(lim_cpu)  # type: ignore[arg-type]
        def_req_m = parse_cpu_millicores(config.default_requests_cpu)
        req_cpu = f"{min(lim_m, def_req_m)}m"
    elif lim_cpu is None:
        req_m = parse_cpu_millicores(req_cpu)
        def_lim_m = parse_cpu_millicores(config.default_limits_cpu)
        lim_cpu = f"{max(req_m, def_lim_m)}m"

    if req_mem is None and lim_mem is None:
        req_mem = config.default_requests_memory
        lim_mem = config.default_limits_memory
    elif req_mem is None:
        lim_b = parse_memory_bytes(lim_mem)  # type: ignore[arg-type]
        def_req_b = parse_memory_bytes(config.default_requests_memory)
        req_mem = config.default_requests_memory if def_req_b <= lim_b else lim_mem
    elif lim_mem is None:
        req_b = parse_memory_bytes(req_mem)
        def_lim_b = parse_memory_bytes(config.default_limits_memory)
        lim_mem = config.default_limits_memory if def_lim_b >= req_b else req_mem

    validate_resource_bounds(
        requests_cpu=req_cpu,
        requests_memory=req_mem,
        limits_cpu=lim_cpu,
        limits_memory=lim_mem,
    )
    return client.V1ResourceRequirements(
        requests={"cpu": req_cpu, "memory": req_mem},  # type: ignore[dict-item]
        limits={"cpu": lim_cpu, "memory": lim_mem},  # type: ignore[dict-item]
    )


def _build_env_vars(stage: WorkflowStage, config: JobBuilderConfig) -> list[client.V1EnvVar] | None:
    if not stage.env:
        return None
    env_vars: list[client.V1EnvVar] = []
    for item in stage.env:
        if config.reject_plaintext_secret_env and is_sensitive_key(item.name) and item.value != "":
            # Never include item.value in error messages or logs.
            raise JobBuildError(
                f"stage '{stage.name}' environment variable '{item.name}' appears sensitive "
                "and must not carry a plaintext literal value",
                code="PLAINTEXT_SECRET_ENV_FORBIDDEN",
            )
        env_vars.append(client.V1EnvVar(name=item.name, value=item.value))
    return env_vars


def redact_job_for_logging(job: client.V1Job) -> dict[str, Any]:
    """Return a sanitized summary of a V1Job with all sensitive env/annotation values redacted."""
    spec = job.spec
    pod_spec = spec.template.spec if spec and spec.template else None
    containers_summary: list[dict[str, Any]] = []
    if pod_spec and pod_spec.containers:
        for container in pod_spec.containers:
            sanitized_env = [
                {
                    "name": env.name,
                    "value": (
                        REDACTED_VALUE
                        if is_sensitive_key(env.name)
                        else (sanitize_message(env.value) if env.value is not None else None)
                    ),
                }
                for env in (container.env or [])
            ]
            containers_summary.append(
                {
                    "name": container.name,
                    "image": container.image,
                    "env": sanitized_env,
                }
            )
    raw_annotations = dict(job.metadata.annotations or {}) if job.metadata else {}
    sanitized_annotations = {
        key: REDACTED_VALUE if is_sensitive_key(key) else sanitize_message(val)
        for key, val in raw_annotations.items()
    }
    return {
        "name": job.metadata.name if job.metadata else None,
        "namespace": job.metadata.namespace if job.metadata else None,
        "labels": dict(job.metadata.labels or {}) if job.metadata else {},
        "annotations": sanitized_annotations,
        "backoff_limit": spec.backoff_limit if spec else None,
        "active_deadline_seconds": spec.active_deadline_seconds if spec else None,
        "containers": containers_summary,
    }


def validate_job_spec(job: client.V1Job) -> None:
    """Validate that a generated V1Job satisfies WorkloadPilot safety and structural invariants."""
    if job.api_version is not None and job.api_version != "batch/v1":
        raise JobBuildError("V1Job.api_version must be 'batch/v1'")
    if job.kind is not None and job.kind != "Job":
        raise JobBuildError("V1Job.kind must be 'Job'")
    if job.metadata is None or not job.metadata.name or not job.metadata.namespace:
        raise JobBuildError("V1Job metadata.name and metadata.namespace are required")
    validate_dns_label(job.metadata.namespace, field_name="job.metadata.namespace")
    validate_dns_subdomain(job.metadata.name, field_name="job.metadata.name")

    if job.spec is None:
        raise JobBuildError("V1Job.spec is required")
    if job.spec.backoff_limit != 0:
        raise JobBuildError(
            "V1Job.spec.backoff_limit must be 0 (WorkloadPilot manages stage retries)"
        )
    if job.spec.completions != 1 or job.spec.parallelism != 1:
        raise JobBuildError("V1Job.spec.completions and parallelism must both be 1")
    if job.spec.active_deadline_seconds is not None and job.spec.active_deadline_seconds < 1:
        raise JobBuildError("V1Job.spec.active_deadline_seconds must be >= 1")
    if job.spec.template is None or job.spec.template.spec is None:
        raise JobBuildError("V1Job.spec.template.spec is required")

    pod_spec = job.spec.template.spec
    if pod_spec.restart_policy != "Never":
        raise JobBuildError("Pod template restart_policy must be 'Never'")
    if pod_spec.automount_service_account_token is not False:
        raise JobBuildError("Pod template automount_service_account_token must be False")

    pod_sc = pod_spec.security_context
    if pod_sc is None or pod_sc.run_as_non_root is not True:
        raise JobBuildError("Pod security_context.run_as_non_root must be True")
    if pod_sc.run_as_user is None or pod_sc.run_as_user == 0:
        raise JobBuildError("Pod security_context.run_as_user must be non-root (> 0)")
    if pod_sc.run_as_group == 0 or pod_sc.fs_group == 0:
        raise JobBuildError("Pod security_context.run_as_group and fs_group must be non-root (> 0)")
    if pod_sc.seccomp_profile is None or pod_sc.seccomp_profile.type not in {
        "RuntimeDefault",
        "Localhost",
    }:
        raise JobBuildError(
            "Pod security_context.seccomp_profile.type must be 'RuntimeDefault' or 'Localhost'"
        )

    if not pod_spec.containers:
        raise JobBuildError("Pod template must define at least one container")

    for container in pod_spec.containers:
        if not container.image:
            raise JobBuildError(f"container '{container.name}' must define an image")
        sc = container.security_context
        if sc is None or sc.allow_privilege_escalation is not False:
            raise JobBuildError(
                f"container '{container.name}' allow_privilege_escalation must be False"
            )
        if sc.privileged is True:
            raise JobBuildError(f"container '{container.name}' must not run privileged")
        if sc.run_as_non_root is not True:
            raise JobBuildError(f"container '{container.name}' run_as_non_root must be True")
        if sc.run_as_user == 0 or sc.run_as_group == 0:
            raise JobBuildError(
                f"container '{container.name}' run_as_user and run_as_group must be non-root (> 0)"
            )
        if sc.capabilities is None or "ALL" not in (sc.capabilities.drop or []):
            raise JobBuildError(f"container '{container.name}' must drop ALL capabilities")
        if (
            container.resources is None
            or not container.resources.requests
            or not container.resources.limits
        ):
            raise JobBuildError(
                f"container '{container.name}' must specify both resource requests and limits"
            )
        validate_resource_bounds(
            requests_cpu=container.resources.requests.get("cpu"),
            requests_memory=container.resources.requests.get("memory"),
            limits_cpu=container.resources.limits.get("cpu"),
            limits_memory=container.resources.limits.get("memory"),
        )


def build_stage_job(
    workflow: BatchWorkflow,
    stage: WorkflowStage,
    *,
    attempt: int = 1,
    effective_stage_timeout_seconds: int | None = None,
    config: JobBuilderConfig | None = None,
) -> client.V1Job:
    """Build a deterministic, security-hardened V1Job for a single stage attempt."""
    cfg = config if config is not None else JobBuilderConfig()
    if attempt < 1:
        raise JobBuildError("attempt must be >= 1", code="INVALID_ATTEMPT")

    stage_names = {s.name for s in workflow.spec.stages}
    if stage.name not in stage_names:
        raise JobBuildError(
            f"stage '{stage.name}' does not belong to workflow '{workflow.metadata.name}'",
            code="UNKNOWN_STAGE",
        )

    if cfg.require_owner_uid and not workflow.metadata.uid:
        raise JobBuildError(
            f"workflow '{workflow.metadata.name}' metadata.uid is required for OwnerReference",
            code="MISSING_OWNER_UID",
        )

    validate_image_reference(stage.image)
    for cmd_item in stage.command:
        if not cmd_item.strip():
            raise JobBuildError(
                f"stage '{stage.name}' command entries must not be empty",
                code="EMPTY_COMMAND_ITEM",
            )
    if stage.working_dir is not None and not stage.working_dir.startswith("/"):
        raise JobBuildError(
            f"stage '{stage.name}' workingDir must be an absolute POSIX path",
            code="RELATIVE_WORKING_DIR",
        )

    namespace = validate_dns_label(workflow.metadata.namespace, field_name="metadata.namespace")
    job_name = format_job_name(workflow.metadata.name, stage.name, attempt=attempt)
    labels = _build_labels(workflow, stage, attempt, job_name)
    annotations = _build_annotations(workflow)

    owner_references: list[client.V1OwnerReference] = []
    if workflow.metadata.uid:
        owner_references.append(
            client.V1OwnerReference(
                api_version=API_GROUP_VERSION,
                kind=WORKFLOW_KIND,
                name=workflow.metadata.name,
                uid=workflow.metadata.uid,
                controller=True,
                block_owner_deletion=True,
            )
        )

    deadline = (
        effective_stage_timeout_seconds
        if effective_stage_timeout_seconds is not None
        else resolve_effective_stage_timeout(stage, workflow.spec).value
    )
    if deadline < 1:
        raise JobBuildError("effective_stage_timeout_seconds must be >= 1", code="INVALID_TIMEOUT")
    if cfg.active_deadline_seconds_cap is not None:
        deadline = min(deadline, cfg.active_deadline_seconds_cap)

    ttl_seconds = resolve_effective_ttl_seconds(workflow.spec).value
    resources = _build_resources(stage, cfg)
    env_vars = _build_env_vars(stage, cfg)

    container = client.V1Container(
        name="stage",
        image=stage.image,
        image_pull_policy=stage.image_pull_policy.value,
        command=list(stage.command) if stage.command else None,
        args=list(stage.args) if stage.args else None,
        env=env_vars,
        working_dir=stage.working_dir,
        resources=resources,
        security_context=client.V1SecurityContext(
            allow_privilege_escalation=False,
            read_only_root_filesystem=cfg.read_only_root_filesystem,
            run_as_non_root=True,
            run_as_user=cfg.run_as_user,
            run_as_group=cfg.run_as_group,
            capabilities=client.V1Capabilities(drop=["ALL"]),
        ),
    )

    pod_spec = client.V1PodSpec(
        restart_policy="Never",
        automount_service_account_token=cfg.automount_service_account_token,
        service_account_name=cfg.service_account_name,
        security_context=client.V1PodSecurityContext(
            run_as_non_root=True,
            run_as_user=cfg.run_as_user,
            run_as_group=cfg.run_as_group,
            fs_group=cfg.fs_group,
            seccomp_profile=client.V1SeccompProfile(type=cfg.seccomp_profile_type),
        ),
        containers=[container],
    )

    pod_template = client.V1PodTemplateSpec(
        metadata=client.V1ObjectMeta(
            labels=dict(labels),
            annotations=dict(annotations) if annotations else None,
        ),
        spec=pod_spec,
    )

    job = client.V1Job(
        api_version="batch/v1",
        kind="Job",
        metadata=client.V1ObjectMeta(
            name=job_name,
            namespace=namespace,
            labels=labels,
            annotations=annotations if annotations else None,
            owner_references=owner_references if owner_references else None,
        ),
        spec=client.V1JobSpec(
            backoff_limit=0,
            completions=1,
            parallelism=1,
            active_deadline_seconds=deadline,
            ttl_seconds_after_finished=ttl_seconds,
            template=pod_template,
        ),
    )
    validate_job_spec(job)
    return job


def build_stage_job_by_name(
    workflow: BatchWorkflow,
    stage_name: str,
    *,
    attempt: int = 1,
    effective_stage_timeout_seconds: int | None = None,
    config: JobBuilderConfig | None = None,
) -> client.V1Job:
    """Look up a stage by name on `workflow` and build its V1Job."""
    for stage in workflow.spec.stages:
        if stage.name == stage_name:
            return build_stage_job(
                workflow,
                stage,
                attempt=attempt,
                effective_stage_timeout_seconds=effective_stage_timeout_seconds,
                config=config,
            )
    raise JobBuildError(
        f"stage '{stage_name}' not found in workflow '{workflow.metadata.name}'",
        code="UNKNOWN_STAGE",
    )


__all__ = [
    "ANNOTATION_WORKFLOW_UID",
    "LABEL_ATTEMPT",
    "LABEL_MANAGED_BY",
    "LABEL_PART_OF",
    "LABEL_STAGE",
    "LABEL_WORKFLOW",
    "JobBuildError",
    "JobBuilderConfig",
    "build_stage_job",
    "build_stage_job_by_name",
    "redact_job_for_logging",
    "validate_job_spec",
]
