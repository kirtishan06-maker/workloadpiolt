"""Unit tests for explicit policy inheritance and bounded defaults."""

import pytest

from workloadpilot.domain.enums import FailurePolicy, PullPolicy
from workloadpilot.domain.models import (
    ResourceQuantities,
    ResourceRequirements,
    RetryPolicy,
    WorkflowSpec,
    WorkflowStage,
)
from workloadpilot.domain.policies import (
    DEFAULT_RETRY_POLICY,
    DEFAULT_STAGE_TIMEOUT_SECONDS,
    DEFAULT_TTL_SECONDS_AFTER_FINISHED,
    DEFAULT_WORKFLOW_TIMEOUT_SECONDS,
    PolicySource,
    resolve_effective_retry_policy,
    resolve_effective_stage_policies,
    resolve_effective_stage_timeout,
    resolve_effective_ttl_seconds,
    resolve_effective_workflow_timeout,
)


@pytest.mark.unit
def test_retry_policy_precedence_stage_overrides_workflow_and_default() -> None:
    wf_retry = RetryPolicy(max_retries=2, backoff_seconds=15, max_backoff_seconds=120)
    stage_retry = RetryPolicy(
        max_retries=4, backoff_seconds=5, max_backoff_seconds=60, jitter=False
    )

    stage_override = WorkflowStage(name="s-stage", image="alpine", retry_policy=stage_retry)
    stage_inherit = WorkflowStage(name="s-inherit", image="alpine")

    spec_with_default = WorkflowSpec(
        stages=[stage_override, stage_inherit],
        default_retry_policy=wf_retry,
    )
    resolved_stage = resolve_effective_retry_policy(stage_override, spec_with_default)
    assert resolved_stage.source == PolicySource.STAGE
    assert resolved_stage.policy == stage_retry

    resolved_wf = resolve_effective_retry_policy(stage_inherit, spec_with_default)
    assert resolved_wf.source == PolicySource.WORKFLOW
    assert resolved_wf.policy == wf_retry

    spec_without_default = WorkflowSpec(stages=[stage_inherit])
    resolved_default = resolve_effective_retry_policy(stage_inherit, spec_without_default)
    assert resolved_default.source == PolicySource.DEFAULT
    assert resolved_default.policy == DEFAULT_RETRY_POLICY
    assert resolved_default.policy.max_retries == 0


@pytest.mark.unit
def test_timeout_precedence_stage_workflow_and_bounded_defaults() -> None:
    s_explicit = WorkflowStage(name="s-explicit", image="alpine", timeout_seconds=120)
    s_inherited = WorkflowStage(name="s-inherited", image="alpine")

    # 1. Stage-level overrides workflow-level
    spec_with_timeout = WorkflowSpec(stages=[s_explicit, s_inherited], timeout_seconds=1800)
    t_stage = resolve_effective_stage_timeout(s_explicit, spec_with_timeout)
    assert t_stage.source == PolicySource.STAGE
    assert t_stage.value == 120

    # 2. Workflow-level overrides documented default
    t_wf = resolve_effective_stage_timeout(s_inherited, spec_with_timeout)
    assert t_wf.source == PolicySource.WORKFLOW
    assert t_wf.value == 1800

    wf_timeout = resolve_effective_workflow_timeout(spec_with_timeout)
    assert wf_timeout.source == PolicySource.WORKFLOW
    assert wf_timeout.value == 1800

    # 3. Missing values fall back to documented bounded defaults (never None / unlimited)
    spec_no_timeout = WorkflowSpec(stages=[s_inherited])
    t_default = resolve_effective_stage_timeout(s_inherited, spec_no_timeout)
    assert t_default.source == PolicySource.DEFAULT
    assert t_default.value == DEFAULT_STAGE_TIMEOUT_SECONDS
    assert t_default.value > 0

    wf_default = resolve_effective_workflow_timeout(spec_no_timeout)
    assert wf_default.source == PolicySource.DEFAULT
    assert wf_default.value == DEFAULT_WORKFLOW_TIMEOUT_SECONDS
    assert wf_default.value > 0


@pytest.mark.unit
def test_ttl_precedence_and_effective_stage_policies_bundle() -> None:
    stage = WorkflowStage(
        name="train",
        image="python:3.12-slim",
        image_pull_policy=PullPolicy.ALWAYS,
        resources=ResourceRequirements(
            requests=ResourceQuantities(cpu="0.25", memory="512Mi"),
            limits=ResourceQuantities(cpu="1", memory="1Gi"),
        ),
    )
    spec_explicit_ttl = WorkflowSpec(
        stages=[stage],
        failure_policy=FailurePolicy.CONTINUE_INDEPENDENT,
        ttl_seconds_after_finished=900,
    )
    ttl_wf = resolve_effective_ttl_seconds(spec_explicit_ttl)
    assert ttl_wf.source == PolicySource.WORKFLOW
    assert ttl_wf.value == 900

    spec_null_ttl = WorkflowSpec(stages=[stage], ttl_seconds_after_finished=None)
    ttl_default = resolve_effective_ttl_seconds(spec_null_ttl)
    assert ttl_default.source == PolicySource.DEFAULT
    assert ttl_default.value == DEFAULT_TTL_SECONDS_AFTER_FINISHED

    bundle = resolve_effective_stage_policies(stage, spec_explicit_ttl)
    assert bundle.stage_name == "train"
    assert bundle.retry.source == PolicySource.DEFAULT
    assert bundle.timeout.source == PolicySource.DEFAULT
    assert bundle.image_pull_policy == PullPolicy.ALWAYS
    assert bundle.failure_policy == FailurePolicy.CONTINUE_INDEPENDENT
    assert bundle.normalized_resources is not None
    assert bundle.normalized_resources.requests is not None
    assert bundle.normalized_resources.requests.cpu_millicores == 250
    assert bundle.normalized_resources.requests.memory_bytes == 512 * 1024 * 1024
