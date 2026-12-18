"""Explainable scheduling decisions for WorkloadPilot DAG execution."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from workloadpilot.domain.dag import WorkflowDAG
from workloadpilot.domain.enums import StagePhase, WorkflowPhase
from workloadpilot.domain.models import BatchWorkflow, StageStatus


class SchedulingReasonCode(StrEnum):
    """Stable machine-readable reason codes explaining scheduler decisions."""

    SCHEDULED = "SCHEDULED"
    READY_WAITING_SLOT = "READY_WAITING_SLOT"
    WAITING_DEPENDENCIES = "WAITING_DEPENDENCIES"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    RETRY_BACKOFF = "RETRY_BACKOFF"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    WORKFLOW_SUSPENDED = "WORKFLOW_SUSPENDED"
    WORKFLOW_QUEUED = "WORKFLOW_QUEUED"
    DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
    ADMISSION_DEFERRED = "ADMISSION_DEFERRED"


class SchedulingDecision(BaseModel):
    """Structured explanation of why a stage is in its current scheduling state."""

    model_config = ConfigDict(frozen=True)

    stage_name: str
    phase: StagePhase
    reason_code: SchedulingReasonCode
    explanation: str
    blocking_dependencies: tuple[str, ...] = ()
    next_retry_at: datetime | None = None
    attempts: int = 0


def explain_workflow_scheduling(
    workflow: BatchWorkflow,
    dag: WorkflowDAG,
    *,
    now_utc: datetime | None = None,
) -> list[SchedulingDecision]:
    """Generate deterministic, human-readable scheduling explanations for every stage."""
    wf_status = workflow.status
    wf_phase = wf_status.phase if wf_status is not None else WorkflowPhase.PENDING
    stages_map = wf_status.stages if wf_status is not None else {}
    is_queued = bool(
        wf_status is not None
        and wf_phase == WorkflowPhase.PENDING
        and any(c.type == "Queued" and c.status == "True" for c in wf_status.conditions)
    )

    decisions: list[SchedulingDecision] = []
    for stage_name in dag.stage_order:
        st = stages_map.get(stage_name, StageStatus(phase=StagePhase.PENDING))
        deps = dag.dependencies_of(stage_name)
        unmet = tuple(
            dep
            for dep in deps
            if stages_map.get(dep, StageStatus(phase=StagePhase.PENDING)).phase
            != StagePhase.SUCCEEDED
        )

        if st.phase == StagePhase.SUCCEEDED:
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.SUCCEEDED,
                    explanation=(
                        f"Stage '{stage_name}' completed successfully "
                        f"after {st.attempts} attempt(s)."
                    ),
                    attempts=st.attempts,
                )
            )
            continue

        if st.phase == StagePhase.FAILED:
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.FAILED,
                    explanation=st.message
                    or f"Stage '{stage_name}' failed ({st.reason or 'unknown'}).",
                    attempts=st.attempts,
                )
            )
            continue

        if st.phase == StagePhase.SKIPPED:
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.SKIPPED,
                    explanation=st.message
                    or f"Stage '{stage_name}' was skipped ({st.reason or 'policy'}).",
                    attempts=st.attempts,
                )
            )
            continue

        if st.phase == StagePhase.RUNNING:
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.RUNNING,
                    explanation=(
                        f"Stage '{stage_name}' attempt {st.attempts} is running as Job "
                        f"'{st.current_job_name or 'pending'}'."
                    ),
                    attempts=st.attempts,
                )
            )
            continue

        if st.phase == StagePhase.WAITING_APPROVAL:
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.WAITING_APPROVAL,
                    explanation=(f"Stage '{stage_name}' is paused at a human approval gate."),
                    attempts=st.attempts,
                )
            )
            continue

        if st.phase == StagePhase.RETRYING:
            wait_detail = (
                f" until {st.next_retry_at.isoformat()}" if st.next_retry_at is not None else ""
            )
            if now_utc is not None and st.next_retry_at is not None and now_utc >= st.next_retry_at:
                explanation = (
                    f"Stage '{stage_name}' retry backoff elapsed; eligible for attempt "
                    f"{st.attempts + 1}."
                )
            else:
                explanation = (
                    f"Stage '{stage_name}' is waiting in retry backoff{wait_detail} "
                    f"before attempt {st.attempts + 1}."
                )
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.RETRY_BACKOFF,
                    explanation=explanation,
                    next_retry_at=st.next_retry_at,
                    attempts=st.attempts,
                )
            )
            continue

        if workflow.spec.suspend or wf_phase == WorkflowPhase.SUSPENDED:
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.WORKFLOW_SUSPENDED,
                    explanation=(
                        "Workflow is suspended (spec.suspend=true); new stages are paused."
                    ),
                    blocking_dependencies=unmet,
                    attempts=st.attempts,
                )
            )
            continue

        if is_queued:
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.WORKFLOW_QUEUED,
                    explanation=(
                        "Workflow is queued because global "
                        "max_concurrent_workflows capacity is full."
                    ),
                    blocking_dependencies=unmet,
                    attempts=st.attempts,
                )
            )
            continue

        if unmet:
            decisions.append(
                SchedulingDecision(
                    stage_name=stage_name,
                    phase=st.phase,
                    reason_code=SchedulingReasonCode.WAITING_DEPENDENCIES,
                    explanation=(
                        f"Waiting for upstream dependencies to succeed: {', '.join(unmet)}."
                    ),
                    blocking_dependencies=unmet,
                    attempts=st.attempts,
                )
            )
            continue

        decisions.append(
            SchedulingDecision(
                stage_name=stage_name,
                phase=st.phase,
                reason_code=SchedulingReasonCode.READY_WAITING_SLOT,
                explanation=(
                    f"All dependencies satisfied for stage '{stage_name}'; "
                    "awaiting an available parallel execution slot."
                ),
                attempts=st.attempts,
            )
        )

    return decisions


__all__ = [
    "SchedulingDecision",
    "SchedulingReasonCode",
    "explain_workflow_scheduling",
]
