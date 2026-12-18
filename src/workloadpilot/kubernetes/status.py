"""Status subresource serialization, parsing, and Job-to-Stage/Workflow status conversion."""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Literal

from workloadpilot.domain import (
    TERMINAL_STAGE_PHASES,
    TERMINAL_WORKFLOW_PHASES,
    BatchWorkflow,
    Clock,
    RandomSource,
    RetryEvaluation,
    StagePhase,
    StageStatus,
    StatusCondition,
    WorkflowDAG,
    WorkflowPhase,
    WorkflowStage,
    WorkflowStatus,
    complete_stage_attempt_succeeded,
    derive_workflow_phase,
    ensure_utc_datetime,
    evaluate_stage_failure,
    summarize_workflow_counts,
    utc_now,
)
from workloadpilot.kubernetes.observers import (
    JobObservation,
    ObservedJobState,
    PodTerminationObservation,
)
from workloadpilot.observability.logging import sanitize_message


def build_workflow_status_patch(
    status: WorkflowStatus,
    *,
    resource_version: str | None = None,
) -> dict[str, Any]:
    """Serialize a domain WorkflowStatus into a Kubernetes `.status` merge-patch body."""
    status_dict = status.model_dump(by_alias=True, exclude_none=True, mode="json")
    if not status.conditions:
        status_dict.pop("conditions", None)
    patch: dict[str, Any] = {"status": status_dict}
    if resource_version is not None and resource_version.strip():
        patch["metadata"] = {"resourceVersion": resource_version.strip()}
    return patch


def merge_status_conditions(
    existing: Sequence[StatusCondition],
    updates: Sequence[StatusCondition],
    *,
    observed_generation: int | None = None,
    now: datetime | None = None,
) -> list[StatusCondition]:
    """Merge status conditions preserving lastTransitionTime when status is unchanged."""
    now_utc = ensure_utc_datetime(now if now is not None else utc_now(), field_name="now")
    merged: dict[str, StatusCondition] = {cond.type: cond for cond in existing}
    order: list[str] = [cond.type for cond in existing]

    for cond in updates:
        prior = merged.get(cond.type)
        if prior is None:
            order.append(cond.type)
            last_transition = cond.last_transition_time or now_utc
        elif prior.status == cond.status:
            last_transition = prior.last_transition_time or cond.last_transition_time or now_utc
        else:
            last_transition = cond.last_transition_time or now_utc
        merged[cond.type] = cond.model_copy(
            update={
                "last_transition_time": last_transition,
                "observed_generation": (
                    cond.observed_generation
                    if cond.observed_generation is not None
                    else observed_generation
                ),
                "message": sanitize_message(cond.message) if cond.message is not None else None,
            }
        )
    return [merged[key] for key in order]


def make_condition(
    condition_type: str,
    status: Literal["True", "False", "Unknown"],
    *,
    reason: str | None = None,
    message: str | None = None,
    observed_generation: int | None = None,
    now: datetime | None = None,
) -> StatusCondition:
    """Create a sanitized StatusCondition helper object."""
    now_utc = ensure_utc_datetime(now if now is not None else utc_now(), field_name="now")
    return StatusCondition(
        type=condition_type,
        status=status,
        reason=reason,
        message=sanitize_message(message) if message is not None else None,
        last_transition_time=now_utc,
        observed_generation=observed_generation,
    )


def _merge_stage_status(latest: StageStatus, desired: StageStatus) -> StageStatus:
    """Merge two StageStatus snapshots without losing attempts or historical timestamps."""
    if latest.phase in TERMINAL_STAGE_PHASES and desired.phase not in TERMINAL_STAGE_PHASES:
        # Never regress a terminal stage back to a non-terminal phase during a conflict merge.
        return latest
    if desired.attempts < latest.attempts:
        return latest
    started_candidates = [t for t in (latest.started_at, desired.started_at) if t is not None]
    started_at = min(started_candidates) if started_candidates else None
    finished_at = desired.finished_at or latest.finished_at
    if desired.phase not in TERMINAL_STAGE_PHASES:
        finished_at = None
    attempt_started_at = desired.attempt_started_at or latest.attempt_started_at
    attempt_finished_at = (
        desired.attempt_finished_at
        if desired.attempts > latest.attempts or desired.attempt_finished_at is not None
        else latest.attempt_finished_at
    )
    if (
        started_at is not None
        and attempt_started_at is not None
        and attempt_started_at < started_at
    ):
        attempt_started_at = started_at
    if (
        attempt_started_at is not None
        and attempt_finished_at is not None
        and attempt_finished_at < attempt_started_at
    ):
        attempt_finished_at = None
    if (
        finished_at is not None
        and attempt_started_at is not None
        and finished_at < attempt_started_at
    ):
        finished_at = attempt_started_at
    return desired.model_copy(
        update={
            "attempts": max(latest.attempts, desired.attempts),
            "started_at": started_at,
            "finished_at": finished_at,
            "attempt_started_at": attempt_started_at,
            "attempt_finished_at": attempt_finished_at,
        }
    )


def merge_workflow_statuses(
    latest: WorkflowStatus,
    desired: WorkflowStatus,
    *,
    observed_generation: int | None = None,
    now: datetime | None = None,
) -> WorkflowStatus:
    """Conflict-safe merge of persisted latest status with newly computed desired status."""
    gen_candidates = [
        g
        for g in (latest.observed_generation, desired.observed_generation, observed_generation)
        if g is not None
    ]
    merged_gen = max(gen_candidates) if gen_candidates else None

    started_candidates = [t for t in (latest.started_at, desired.started_at) if t is not None]
    started_at = min(started_candidates) if started_candidates else None

    merged_conditions = merge_status_conditions(
        latest.conditions,
        desired.conditions,
        observed_generation=merged_gen,
        now=now,
    )

    if latest.phase in TERMINAL_WORKFLOW_PHASES:
        # Never overwrite an already-terminal workflow with a non-terminal status.
        return latest.model_copy(
            update={
                "observed_generation": merged_gen,
                "started_at": started_at,
                "conditions": merged_conditions,
            }
        )

    merged_stages: dict[str, StageStatus] = {}
    stage_names = list(dict.fromkeys([*latest.stages.keys(), *desired.stages.keys()]))
    for name in stage_names:
        if name in latest.stages and name in desired.stages:
            merged_stages[name] = _merge_stage_status(latest.stages[name], desired.stages[name])
        elif name in desired.stages:
            merged_stages[name] = desired.stages[name]
        else:
            merged_stages[name] = latest.stages[name]

    finished_at = desired.finished_at or latest.finished_at
    if desired.phase not in TERMINAL_WORKFLOW_PHASES:
        finished_at = None
    if started_at is not None and finished_at is not None and finished_at < started_at:
        finished_at = started_at

    return desired.model_copy(
        update={
            "observed_generation": merged_gen,
            "started_at": started_at,
            "finished_at": finished_at,
            "stages": merged_stages,
            "conditions": merged_conditions,
        }
    )


def parse_workflow_status(raw_workflow: Mapping[str, Any]) -> WorkflowStatus | None:
    """Parse the `.status` section of a raw BatchWorkflow custom object into WorkflowStatus."""
    raw_status = raw_workflow.get("status")
    if raw_status is None:
        return None
    return WorkflowStatus.model_validate(raw_status)


def parse_batch_workflow(raw_workflow: Mapping[str, Any]) -> BatchWorkflow:
    """Validate and convert a raw Kubernetes BatchWorkflow dict into a BatchWorkflow model."""
    return BatchWorkflow.model_validate(raw_workflow)


def initialize_workflow_status(workflow: BatchWorkflow) -> WorkflowStatus:
    """Create initial Pending WorkflowStatus entries for every stage in a BatchWorkflow."""
    existing = workflow.status
    stages: dict[str, StageStatus] = {}
    for stage in workflow.spec.stages:
        if existing is not None and stage.name in existing.stages:
            stages[stage.name] = existing.stages[stage.name]
        else:
            stages[stage.name] = StageStatus(phase=StagePhase.PENDING)

    if existing is not None:
        return existing.model_copy(
            update={
                "observed_generation": workflow.metadata.generation,
                "stages": stages,
            }
        )

    return WorkflowStatus(
        phase=WorkflowPhase.PENDING,
        observed_generation=workflow.metadata.generation,
        stages=stages,
    )


def apply_job_observation_to_stage_status(
    stage: WorkflowStage,
    workflow: BatchWorkflow,
    stage_status: StageStatus,
    job_observation: JobObservation,
    *,
    pod_observation: PodTerminationObservation | None = None,
    workflow_status: WorkflowStatus | None = None,
    retryable: bool = True,
    now: datetime | None = None,
    clock: Clock = utc_now,
    rng: RandomSource = random.random,
) -> tuple[StageStatus, RetryEvaluation | None]:
    """Convert an observed Kubernetes Job state into a domain StageStatus update."""
    if stage_status.phase != StagePhase.RUNNING:
        return stage_status, None

    if job_observation.state in {ObservedJobState.ACTIVE, ObservedJobState.UNKNOWN}:
        if job_observation.job_name and not stage_status.current_job_name:
            return stage_status.model_copy(
                update={"current_job_name": job_observation.job_name}
            ), None
        return stage_status, None

    observed_time = job_observation.completion_time or now or clock()
    now_utc = ensure_utc_datetime(observed_time, field_name="observed_time")

    if job_observation.state == ObservedJobState.SUCCEEDED:
        updated = complete_stage_attempt_succeeded(
            stage_status,
            reason=job_observation.reason or "JobSucceeded",
            message=(
                sanitize_message(job_observation.message)
                if job_observation.message is not None
                else None
            ),
            now=now_utc,
        )
        return updated, None

    # ObservedJobState.FAILED
    raw_reason = (
        (pod_observation.reason if pod_observation and pod_observation.reason else None)
        or job_observation.reason
        or "JobFailed"
    )
    raw_message = (
        pod_observation.message if pod_observation and pod_observation.message else None
    ) or job_observation.message
    sanitized_msg = sanitize_message(raw_message) if raw_message is not None else None
    exit_code = pod_observation.exit_code if pod_observation else None
    if exit_code is not None and exit_code < 0:
        exit_code = None

    evaluation = evaluate_stage_failure(
        stage,
        workflow.spec,
        stage_status,
        exit_code=exit_code,
        reason=raw_reason,
        message=sanitized_msg,
        retryable=retryable,
        workflow_status=workflow_status,
        now=now_utc,
        rng=rng,
    )
    return evaluation.updated_status, evaluation


def build_workflow_status(
    workflow: BatchWorkflow,
    dag: WorkflowDAG,
    stage_statuses: Mapping[str, StageStatus],
    *,
    current_status: WorkflowStatus | None = None,
    deadline_exceeded: bool = False,
    message: str | None = None,
    conditions: Sequence[StatusCondition] | None = None,
    now: datetime | None = None,
    clock: Clock = utc_now,
) -> WorkflowStatus:
    """Derive and construct an updated WorkflowStatus from stage statuses and DAG."""
    now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
    prior = current_status if current_status is not None else workflow.status
    current_phase = prior.phase if prior is not None else WorkflowPhase.PENDING

    next_phase = derive_workflow_phase(
        workflow.spec,
        dag,
        stage_statuses,
        current_phase=current_phase,
        deadline_exceeded=deadline_exceeded,
    )
    counts = summarize_workflow_counts(dag, stage_statuses)

    started_at: datetime | None = prior.started_at if prior is not None else None
    if started_at is None and next_phase not in {WorkflowPhase.PENDING, WorkflowPhase.SUSPENDED}:
        started_at = now_utc

    finished_at: datetime | None = prior.finished_at if prior is not None else None
    if next_phase in TERMINAL_WORKFLOW_PHASES and finished_at is None:
        finished_at = now_utc
    elif next_phase not in TERMINAL_WORKFLOW_PHASES:
        finished_at = None

    normalized_stages = {
        name: stage_statuses.get(name, StageStatus(phase=StagePhase.PENDING))
        for name in dag.stage_order
    }
    resolved_message = (
        sanitize_message(message)
        if message is not None
        else (prior.message if prior is not None else None)
    )

    resolved_conditions = merge_status_conditions(
        prior.conditions if prior is not None else (),
        conditions if conditions is not None else (),
        observed_generation=workflow.metadata.generation,
        now=now_utc,
    )

    return WorkflowStatus(
        phase=next_phase,
        observed_generation=workflow.metadata.generation,
        message=resolved_message,
        started_at=started_at,
        finished_at=finished_at,
        active_stages=counts.active_stages,
        succeeded_stages=counts.succeeded_stages,
        failed_stages=counts.failed_stages,
        stages=normalized_stages,
        conditions=resolved_conditions,
    )


__all__ = [
    "apply_job_observation_to_stage_status",
    "build_workflow_status",
    "build_workflow_status_patch",
    "initialize_workflow_status",
    "make_condition",
    "merge_status_conditions",
    "merge_workflow_statuses",
    "parse_batch_workflow",
    "parse_workflow_status",
]
