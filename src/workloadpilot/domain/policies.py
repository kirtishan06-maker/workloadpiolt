"""Explicit policy inheritance and bounded defaults for BatchWorkflow stages."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from workloadpilot.domain.enums import FailurePolicy, PullPolicy
from workloadpilot.domain.models import RetryPolicy, WorkflowSpec, WorkflowStage
from workloadpilot.domain.validation import NormalizedResources, normalize_stage_resources

# Documented bounded defaults (missing values never silently become unlimited).
DEFAULT_MAX_RETRIES = 0
DEFAULT_BACKOFF_SECONDS = 10
DEFAULT_MAX_BACKOFF_SECONDS = 300
DEFAULT_BACKOFF_MULTIPLIER = 2.0
DEFAULT_RETRY_JITTER = True

DEFAULT_STAGE_TIMEOUT_SECONDS = 3600
DEFAULT_WORKFLOW_TIMEOUT_SECONDS = 14400
DEFAULT_TTL_SECONDS_AFTER_FINISHED = 3600

DEFAULT_RETRY_POLICY = RetryPolicy(
    max_retries=DEFAULT_MAX_RETRIES,
    backoff_seconds=DEFAULT_BACKOFF_SECONDS,
    max_backoff_seconds=DEFAULT_MAX_BACKOFF_SECONDS,
    backoff_multiplier=DEFAULT_BACKOFF_MULTIPLIER,
    jitter=DEFAULT_RETRY_JITTER,
)


class PolicySource(StrEnum):
    """Origin of an effective policy value after precedence resolution."""

    STAGE = "stage"
    WORKFLOW = "workflow"
    DEFAULT = "default"


class ResolvedRetryPolicy(BaseModel):
    """Resolved RetryPolicy together with its precedence origin."""

    model_config = ConfigDict(frozen=True)

    policy: RetryPolicy
    source: PolicySource


class ResolvedIntSetting(BaseModel):
    """Resolved bounded integer setting together with its precedence origin."""

    model_config = ConfigDict(frozen=True)

    value: int
    source: PolicySource


class EffectiveStagePolicies(BaseModel):
    """Complete resolved execution policies for a single stage."""

    model_config = ConfigDict(frozen=True)

    stage_name: str
    retry: ResolvedRetryPolicy
    timeout: ResolvedIntSetting
    image_pull_policy: PullPolicy
    failure_policy: FailurePolicy
    normalized_resources: NormalizedResources | None = None


def resolve_effective_retry_policy(
    stage: WorkflowStage,
    spec: WorkflowSpec,
) -> ResolvedRetryPolicy:
    """Resolve stage retry policy: stage -> workflow default -> documented bounded default."""
    if stage.retry_policy is not None:
        return ResolvedRetryPolicy(policy=stage.retry_policy, source=PolicySource.STAGE)
    if spec.default_retry_policy is not None:
        return ResolvedRetryPolicy(policy=spec.default_retry_policy, source=PolicySource.WORKFLOW)
    return ResolvedRetryPolicy(policy=DEFAULT_RETRY_POLICY, source=PolicySource.DEFAULT)


def resolve_effective_stage_timeout(
    stage: WorkflowStage,
    spec: WorkflowSpec,
) -> ResolvedIntSetting:
    """Resolve stage timeout in seconds: stage -> workflow -> documented bounded default."""
    if stage.timeout_seconds is not None:
        bounded = (
            min(stage.timeout_seconds, spec.timeout_seconds)
            if spec.timeout_seconds is not None
            else stage.timeout_seconds
        )
        return ResolvedIntSetting(value=bounded, source=PolicySource.STAGE)
    if spec.timeout_seconds is not None:
        return ResolvedIntSetting(value=spec.timeout_seconds, source=PolicySource.WORKFLOW)
    return ResolvedIntSetting(value=DEFAULT_STAGE_TIMEOUT_SECONDS, source=PolicySource.DEFAULT)


def resolve_effective_workflow_timeout(spec: WorkflowSpec) -> ResolvedIntSetting:
    """Resolve workflow wall-clock timeout: workflow -> documented bounded default."""
    if spec.timeout_seconds is not None:
        return ResolvedIntSetting(value=spec.timeout_seconds, source=PolicySource.WORKFLOW)
    return ResolvedIntSetting(value=DEFAULT_WORKFLOW_TIMEOUT_SECONDS, source=PolicySource.DEFAULT)


def resolve_effective_ttl_seconds(spec: WorkflowSpec) -> ResolvedIntSetting:
    """Resolve finished-Job TTL in seconds: workflow -> documented bounded default."""
    if spec.ttl_seconds_after_finished is not None:
        return ResolvedIntSetting(
            value=spec.ttl_seconds_after_finished,
            source=PolicySource.WORKFLOW,
        )
    return ResolvedIntSetting(
        value=DEFAULT_TTL_SECONDS_AFTER_FINISHED,
        source=PolicySource.DEFAULT,
    )


def resolve_effective_stage_policies(
    stage: WorkflowStage,
    spec: WorkflowSpec,
) -> EffectiveStagePolicies:
    """Resolve all effective runtime policies and normalized resources for a stage."""
    return EffectiveStagePolicies(
        stage_name=stage.name,
        retry=resolve_effective_retry_policy(stage, spec),
        timeout=resolve_effective_stage_timeout(stage, spec),
        image_pull_policy=stage.image_pull_policy,
        failure_policy=spec.failure_policy,
        normalized_resources=normalize_stage_resources(stage.resources),
    )


__all__ = [
    "DEFAULT_BACKOFF_MULTIPLIER",
    "DEFAULT_BACKOFF_SECONDS",
    "DEFAULT_MAX_BACKOFF_SECONDS",
    "DEFAULT_MAX_RETRIES",
    "DEFAULT_RETRY_JITTER",
    "DEFAULT_RETRY_POLICY",
    "DEFAULT_STAGE_TIMEOUT_SECONDS",
    "DEFAULT_TTL_SECONDS_AFTER_FINISHED",
    "DEFAULT_WORKFLOW_TIMEOUT_SECONDS",
    "EffectiveStagePolicies",
    "PolicySource",
    "ResolvedIntSetting",
    "ResolvedRetryPolicy",
    "resolve_effective_retry_policy",
    "resolve_effective_stage_policies",
    "resolve_effective_stage_timeout",
    "resolve_effective_ttl_seconds",
    "resolve_effective_workflow_timeout",
]
