"""Typed Pydantic v2 domain models for WorkloadPilot BatchWorkflow resources."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel

from workloadpilot.domain.enums import FailurePolicy, PullPolicy, StagePhase, WorkflowPhase
from workloadpilot.domain.validation import (
    DomainValidationError,
    parse_cpu_millicores,
    parse_memory_bytes,
    parse_workflow_yaml_dict,
    validate_dns_label,
    validate_dns_subdomain,
    validate_env_var_name,
    validate_finite_multiplier,
    validate_image_reference,
    validate_resource_bounds,
    validate_stage_references,
)

API_GROUP = "workflows.workloadpilot.dev"
API_VERSION = "v1alpha1"
API_GROUP_VERSION: Literal["workflows.workloadpilot.dev/v1alpha1"] = (
    "workflows.workloadpilot.dev/v1alpha1"
)
WORKFLOW_KIND: Literal["BatchWorkflow"] = "BatchWorkflow"


class _StrictDomainModel(BaseModel):
    """Base model enforcing camelCase/snake_case compatibility and forbidding unknown fields."""

    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="forbid",
    )


class EnvVar(_StrictDomainModel):
    """Environment variable injected into a stage container."""

    name: str
    value: str = ""

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        return validate_env_var_name(value)


class ResourceQuantities(_StrictDomainModel):
    """Kubernetes CPU and memory resource quantities."""

    cpu: str | None = None
    memory: str | None = None

    @field_validator("cpu")
    @classmethod
    def _validate_cpu(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parse_cpu_millicores(value)
        return value.strip()

    @field_validator("memory")
    @classmethod
    def _validate_memory(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parse_memory_bytes(value)
        return value.strip()

    @model_validator(mode="after")
    def _validate_not_empty(self) -> ResourceQuantities:
        if self.cpu is None and self.memory is None:
            raise DomainValidationError("resource quantities must specify at least cpu or memory")
        return self


class ResourceRequirements(_StrictDomainModel):
    """Compute resource requests and limits for a stage container."""

    requests: ResourceQuantities | None = None
    limits: ResourceQuantities | None = None

    @model_validator(mode="after")
    def _validate_requests_within_limits(self) -> ResourceRequirements:
        if self.requests is None and self.limits is None:
            raise DomainValidationError(
                "resource requirements must specify at least requests or limits"
            )
        validate_resource_bounds(
            requests_cpu=self.requests.cpu if self.requests else None,
            requests_memory=self.requests.memory if self.requests else None,
            limits_cpu=self.limits.cpu if self.limits else None,
            limits_memory=self.limits.memory if self.limits else None,
        )
        return self


class RetryPolicy(_StrictDomainModel):
    """Bounded exponential-backoff retry configuration for a stage."""

    max_retries: int = Field(default=0, ge=0, le=20)
    backoff_seconds: int = Field(default=10, ge=1, le=3600)
    max_backoff_seconds: int = Field(default=300, ge=1, le=86400)
    backoff_multiplier: float = Field(default=2.0)
    jitter: bool = True

    @field_validator("backoff_multiplier")
    @classmethod
    def _validate_multiplier(cls, value: float) -> float:
        return validate_finite_multiplier(value)

    @model_validator(mode="after")
    def _validate_backoff_bounds(self) -> RetryPolicy:
        if self.max_backoff_seconds < self.backoff_seconds:
            raise DomainValidationError(
                "max_backoff_seconds must be greater than or equal to backoff_seconds"
            )
        return self


class WorkflowStage(_StrictDomainModel):
    """Single containerized execution stage inside a BatchWorkflow."""

    name: str
    image: str
    image_pull_policy: PullPolicy = PullPolicy.IF_NOT_PRESENT
    command: list[str] = Field(default_factory=list)
    args: list[str] = Field(default_factory=list)
    env: list[EnvVar] = Field(default_factory=list)
    depends_on: list[str] = Field(default_factory=list)
    resources: ResourceRequirements | None = None
    retry_policy: RetryPolicy | None = None
    timeout_seconds: int | None = Field(default=None, ge=1, le=604800)
    working_dir: str | None = None
    requires_approval: bool = False

    @field_validator("name")
    @classmethod
    def _validate_stage_name(cls, value: str) -> str:
        return validate_dns_label(value, field_name="stage.name")

    @field_validator("image")
    @classmethod
    def _validate_image(cls, value: str) -> str:
        return validate_image_reference(value)

    @field_validator("working_dir")
    @classmethod
    def _validate_working_dir(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise DomainValidationError("working_dir must not be empty when specified")
        return stripped

    @field_validator("depends_on")
    @classmethod
    def _validate_depends_on_labels(cls, values: list[str]) -> list[str]:
        return [validate_dns_label(dep, field_name="stage.depends_on") for dep in values]

    @model_validator(mode="after")
    def _validate_stage_invariants(self) -> WorkflowStage:
        seen_env: set[str] = set()
        for env_var in self.env:
            if env_var.name in seen_env:
                raise DomainValidationError(
                    f"stage '{self.name}' defines duplicate env var '{env_var.name}'"
                )
            seen_env.add(env_var.name)

        seen_deps: set[str] = set()
        for dep in self.depends_on:
            if dep == self.name:
                raise DomainValidationError(f"stage '{self.name}' must not depend on itself")
            if dep in seen_deps:
                raise DomainValidationError(
                    f"stage '{self.name}' declares duplicate dependency '{dep}'"
                )
            seen_deps.add(dep)
        return self


class WorkflowSpec(_StrictDomainModel):
    """Desired execution specification for a BatchWorkflow."""

    stages: list[WorkflowStage] = Field(..., min_length=1)
    max_parallel_stages: int = Field(default=4, ge=1, le=100)
    failure_policy: FailurePolicy = FailurePolicy.FAIL_FAST
    suspend: bool = False
    timeout_seconds: int | None = Field(default=None, ge=1, le=2592000)
    ttl_seconds_after_finished: int | None = Field(default=3600, ge=0)
    default_retry_policy: RetryPolicy | None = None

    @model_validator(mode="after")
    def _validate_spec_invariants(self) -> WorkflowSpec:
        validate_stage_references(self.stages)
        if self.timeout_seconds is not None:
            for stage in self.stages:
                if (
                    stage.timeout_seconds is not None
                    and stage.timeout_seconds > self.timeout_seconds
                ):
                    raise DomainValidationError(
                        f"stage '{stage.name}' timeoutSeconds ({stage.timeout_seconds}) "
                        f"must not exceed workflow timeoutSeconds ({self.timeout_seconds})"
                    )
        return self


class WorkflowMetadata(BaseModel):
    """Kubernetes ObjectMeta subset relevant to BatchWorkflow identity."""

    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="ignore",
    )

    name: str
    namespace: str = "default"
    labels: dict[str, str] = Field(default_factory=dict)
    annotations: dict[str, str] = Field(default_factory=dict)
    uid: str | None = None
    generation: int | None = Field(default=None, ge=0)

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        return validate_dns_subdomain(value, field_name="metadata.name")

    @field_validator("namespace")
    @classmethod
    def _validate_namespace(cls, value: str) -> str:
        return validate_dns_label(value, field_name="metadata.namespace")


def _validate_timestamp_order(
    earlier: datetime | None,
    later: datetime | None,
    *,
    earlier_name: str,
    later_name: str,
) -> None:
    """Validate chronological ordering for two optional timestamps."""
    if earlier is not None and later is not None and later < earlier:
        raise DomainValidationError(f"stage status {later_name} must be >= {earlier_name}")


class StageStatus(_StrictDomainModel):
    """Observed execution status for a single workflow stage."""

    phase: StagePhase = StagePhase.PENDING
    attempts: int = Field(default=0, ge=0)
    current_job_name: str | None = None
    reason: str | None = None
    message: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    attempt_started_at: datetime | None = None
    attempt_finished_at: datetime | None = None
    next_retry_at: datetime | None = None
    last_exit_code: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def _validate_timestamps(self) -> StageStatus:
        _validate_timestamp_order(
            self.started_at,
            self.finished_at,
            earlier_name="started_at",
            later_name="finished_at",
        )
        _validate_timestamp_order(
            self.started_at,
            self.attempt_started_at,
            earlier_name="started_at",
            later_name="attempt_started_at",
        )
        _validate_timestamp_order(
            self.attempt_started_at,
            self.attempt_finished_at,
            earlier_name="attempt_started_at",
            later_name="attempt_finished_at",
        )
        _validate_timestamp_order(
            self.attempt_started_at,
            self.finished_at,
            earlier_name="attempt_started_at",
            later_name="finished_at",
        )
        _validate_timestamp_order(
            self.attempt_finished_at,
            self.finished_at,
            earlier_name="attempt_finished_at",
            later_name="finished_at",
        )
        return self


class StatusCondition(_StrictDomainModel):
    """Kubernetes-style status condition for a BatchWorkflow."""

    type: str = Field(..., min_length=1)
    status: Literal["True", "False", "Unknown"]
    reason: str | None = None
    message: str | None = None
    last_transition_time: datetime | None = None
    observed_generation: int | None = Field(default=None, ge=0)


class WorkflowStatus(_StrictDomainModel):
    """Observed overall execution status for a BatchWorkflow."""

    phase: WorkflowPhase = WorkflowPhase.PENDING
    observed_generation: int | None = Field(default=None, ge=0)
    message: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    active_stages: int = Field(default=0, ge=0)
    succeeded_stages: int = Field(default=0, ge=0)
    failed_stages: int = Field(default=0, ge=0)
    stages: dict[str, StageStatus] = Field(default_factory=dict)
    conditions: list[StatusCondition] = Field(default_factory=list)

    @model_validator(mode="after")
    def _validate_timestamps(self) -> WorkflowStatus:
        if (
            self.started_at is not None
            and self.finished_at is not None
            and self.finished_at < self.started_at
        ):
            raise DomainValidationError("workflow status finished_at must be >= started_at")
        return self


class BatchWorkflow(_StrictDomainModel):
    """Top-level BatchWorkflow Custom Resource domain model."""

    api_version: Literal["workflows.workloadpilot.dev/v1alpha1"] = API_GROUP_VERSION
    kind: Literal["BatchWorkflow"] = WORKFLOW_KIND
    metadata: WorkflowMetadata
    spec: WorkflowSpec
    status: WorkflowStatus | None = None

    def to_k8s_dict(self, *, include_status: bool = True) -> dict[str, Any]:
        """Serialize to a Kubernetes-compatible camelCase dictionary."""
        exclude: set[str] = set() if include_status else {"status"}
        return self.model_dump(by_alias=True, exclude_none=True, exclude=exclude, mode="json")

    @classmethod
    def from_yaml(cls, raw_yaml: str) -> BatchWorkflow:
        """Parse and validate a BatchWorkflow from a single-document YAML string."""
        loaded = parse_workflow_yaml_dict(raw_yaml)
        return cls.model_validate(loaded)


__all__ = [
    "API_GROUP",
    "API_GROUP_VERSION",
    "API_VERSION",
    "WORKFLOW_KIND",
    "BatchWorkflow",
    "EnvVar",
    "ResourceQuantities",
    "ResourceRequirements",
    "RetryPolicy",
    "StageStatus",
    "StatusCondition",
    "WorkflowMetadata",
    "WorkflowSpec",
    "WorkflowStage",
    "WorkflowStatus",
]
