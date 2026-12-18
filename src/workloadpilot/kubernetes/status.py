"""Status subresource serialization, parsing, and Job-to-Stage/Workflow status conversion."""

from __future__ import annotations

import random
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from workloadpilot.domain import (
    TERMINAL_WORKFLOW_PHASES,
    BatchWorkflow,
    Clock,
    RandomSource,
    RetryEvaluation,
    StagePhase,
    StageStatus,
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


def build_workflow_status_patch(status: WorkflowStatus) -> dict[str, Any]:
    """Serialize a domain WorkflowStatus into a Kubernetes `.status` merge-patch body."""
    return {
        "status": status.model_dump(by_alias=True, exclude_none=True, mode="json"),
    }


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
    )


__all__ = [
    "apply_job_observation_to_stage_status",
    "build_workflow_status",
    "build_workflow_status_patch",
    "initialize_workflow_status",
    "parse_batch_workflow",
    "parse_workflow_status",
]
