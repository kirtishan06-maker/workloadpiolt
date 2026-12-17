"""Pure-Python workflow and stage state machines and failure-policy evaluation."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType

from pydantic import BaseModel, ConfigDict

from workloadpilot.domain.dag import WorkflowDAG
from workloadpilot.domain.enums import FailurePolicy, StagePhase, WorkflowPhase
from workloadpilot.domain.models import StageStatus, WorkflowSpec
from workloadpilot.domain.validation import DomainValidationError, ensure_utc_datetime

TERMINAL_WORKFLOW_PHASES: frozenset[WorkflowPhase] = frozenset(
    {
        WorkflowPhase.SUCCEEDED,
        WorkflowPhase.FAILED,
        WorkflowPhase.CANCELLED,
    }
)

TERMINAL_STAGE_PHASES: frozenset[StagePhase] = frozenset(
    {
        StagePhase.SUCCEEDED,
        StagePhase.FAILED,
        StagePhase.SKIPPED,
    }
)

SKIPPABLE_STAGE_PHASES: frozenset[StagePhase] = frozenset(
    {
        StagePhase.PENDING,
        StagePhase.READY,
        StagePhase.WAITING_APPROVAL,
        StagePhase.RETRYING,
    }
)

LEGAL_WORKFLOW_TRANSITIONS: MappingProxyType[WorkflowPhase, frozenset[WorkflowPhase]] = (
    MappingProxyType(
        {
            WorkflowPhase.PENDING: frozenset(
                {
                    WorkflowPhase.RUNNING,
                    WorkflowPhase.SUSPENDED,
                    WorkflowPhase.FAILED,
                    WorkflowPhase.CANCELLED,
                }
            ),
            WorkflowPhase.RUNNING: frozenset(
                {
                    WorkflowPhase.SUCCEEDED,
                    WorkflowPhase.FAILED,
                    WorkflowPhase.SUSPENDED,
                    WorkflowPhase.CANCELLED,
                }
            ),
            WorkflowPhase.SUSPENDED: frozenset(
                {
                    WorkflowPhase.PENDING,
                    WorkflowPhase.RUNNING,
                    WorkflowPhase.FAILED,
                    WorkflowPhase.CANCELLED,
                }
            ),
            WorkflowPhase.SUCCEEDED: frozenset(),
            WorkflowPhase.FAILED: frozenset(),
            WorkflowPhase.CANCELLED: frozenset(),
        }
    )
)

LEGAL_STAGE_TRANSITIONS: MappingProxyType[StagePhase, frozenset[StagePhase]] = MappingProxyType(
    {
        StagePhase.PENDING: frozenset(
            {
                StagePhase.READY,
                StagePhase.WAITING_APPROVAL,
                StagePhase.SKIPPED,
                StagePhase.FAILED,
            }
        ),
        StagePhase.READY: frozenset(
            {
                StagePhase.RUNNING,
                StagePhase.PENDING,
                StagePhase.WAITING_APPROVAL,
                StagePhase.SKIPPED,
                StagePhase.FAILED,
            }
        ),
        StagePhase.WAITING_APPROVAL: frozenset(
            {
                StagePhase.READY,
                StagePhase.SKIPPED,
                StagePhase.FAILED,
            }
        ),
        StagePhase.RUNNING: frozenset(
            {
                StagePhase.SUCCEEDED,
                StagePhase.RETRYING,
                StagePhase.FAILED,
            }
        ),
        StagePhase.RETRYING: frozenset(
            {
                StagePhase.READY,
                StagePhase.SKIPPED,
                StagePhase.FAILED,
            }
        ),
        StagePhase.SUCCEEDED: frozenset(),
        StagePhase.FAILED: frozenset(),
        StagePhase.SKIPPED: frozenset(),
    }
)


class InvalidStateTransitionError(DomainValidationError):
    """Raised when a workflow or stage phase transition violates the state machine."""

    def __init__(self, message: str, *, code: str = "INVALID_STATE_TRANSITION") -> None:
        super().__init__(message, code=code)


class StageTerminationRequest(BaseModel):
    """Advisory request for later Kubernetes execution layers to stop an active Job."""

    model_config = ConfigDict(frozen=True)

    stage_name: str
    current_job_name: str | None = None
    reason: str


class FailurePolicyOutcome(BaseModel):
    """Deterministic result of evaluating FailurePolicy against current stage statuses."""

    model_config = ConfigDict(frozen=True)

    stop_scheduling: bool
    stages_to_skip: dict[str, str]
    termination_requests: tuple[StageTerminationRequest, ...]
    workflow_should_fail: bool
    workflow_failure_reason: str | None = None


class WorkflowCounts(BaseModel):
    """Aggregate stage phase counts derived from a WorkflowDAG and stage statuses."""

    model_config = ConfigDict(frozen=True)

    active_stages: int
    succeeded_stages: int
    failed_stages: int
    skipped_stages: int
    retrying_stages: int
    pending_stages: int


def is_terminal_workflow_phase(phase: WorkflowPhase) -> bool:
    """Return True if a WorkflowPhase is terminal."""
    return phase in TERMINAL_WORKFLOW_PHASES


def is_terminal_stage_phase(phase: StagePhase) -> bool:
    """Return True if a StagePhase is terminal."""
    return phase in TERMINAL_STAGE_PHASES


def can_transition_workflow(current: WorkflowPhase, target: WorkflowPhase) -> bool:
    """Return True if transitioning a workflow from `current` to `target` is legal."""
    return target in LEGAL_WORKFLOW_TRANSITIONS[current]


def transition_workflow_phase(
    current: WorkflowPhase,
    target: WorkflowPhase,
) -> WorkflowPhase:
    """Validate and return `target` WorkflowPhase, or raise InvalidStateTransitionError."""
    if not can_transition_workflow(current, target):
        raise InvalidStateTransitionError(
            f"illegal workflow phase transition: {current.value} -> {target.value}"
        )
    return target


def can_transition_stage(current: StagePhase, target: StagePhase) -> bool:
    """Return True if transitioning a stage from `current` to `target` is legal."""
    return target in LEGAL_STAGE_TRANSITIONS[current]


def transition_stage_phase(current: StagePhase, target: StagePhase) -> StagePhase:
    """Validate and return `target` StagePhase, guarding controlled Running transitions.

    Direct generic transitions into `StagePhase.RUNNING` are blocked so callers cannot
    bypass `begin_stage_attempt()` (which enforces Ready state, retry budget, deadlines,
    attempt increment, timestamps, and clearing `next_retry_at`).
    """
    if target == StagePhase.RUNNING and current == StagePhase.READY:
        raise InvalidStateTransitionError(
            "stage transition Ready -> Running must use begin_stage_attempt() to enforce "
            "retry budget, attempt increment, and timestamp invariants",
            code="USE_BEGIN_STAGE_ATTEMPT",
        )
    if not can_transition_stage(current, target):
        raise InvalidStateTransitionError(
            f"illegal stage phase transition: {current.value} -> {target.value}"
        )
    return target


def _stage_phase_for(name: str, stage_statuses: Mapping[str, StageStatus]) -> StagePhase:
    status = stage_statuses.get(name)
    return status.phase if status is not None else StagePhase.PENDING


def apply_failure_policy(
    dag: WorkflowDAG,
    failure_policy: FailurePolicy,
    stage_statuses: Mapping[str, StageStatus],
) -> FailurePolicyOutcome:
    """Evaluate FailFast or ContinueIndependent without ever skipping Running stages."""
    failed_stages = [
        name
        for name in dag.stage_order
        if _stage_phase_for(name, stage_statuses) == StagePhase.FAILED
    ]
    if not failed_stages:
        return FailurePolicyOutcome(
            stop_scheduling=False,
            stages_to_skip={},
            termination_requests=(),
            workflow_should_fail=False,
            workflow_failure_reason=None,
        )

    running_stages = [
        name
        for name in dag.stage_order
        if _stage_phase_for(name, stage_statuses) == StagePhase.RUNNING
    ]

    if failure_policy == FailurePolicy.FAIL_FAST:
        stages_to_skip = {
            name: "WorkflowFailFast"
            for name in dag.stage_order
            if _stage_phase_for(name, stage_statuses) in SKIPPABLE_STAGE_PHASES
        }
        termination_requests = tuple(
            StageTerminationRequest(
                stage_name=name,
                current_job_name=(
                    stage_statuses[name].current_job_name if name in stage_statuses else None
                ),
                reason="WorkflowFailFast",
            )
            for name in running_stages
        )
        return FailurePolicyOutcome(
            stop_scheduling=True,
            stages_to_skip=stages_to_skip,
            termination_requests=termination_requests,
            workflow_should_fail=len(running_stages) == 0,
            workflow_failure_reason="WorkflowFailFast",
        )

    # ContinueIndependent: skip eligible unstarted descendants of failed stages only.
    descendant_set: set[str] = set()
    for failed_name in failed_stages:
        descendant_set.update(dag.descendants_of(failed_name))

    stages_to_skip = {
        name: "UpstreamStageFailed"
        for name in dag.stage_order
        if name in descendant_set
        and _stage_phase_for(name, stage_statuses) in SKIPPABLE_STAGE_PHASES
    }

    remaining_non_terminal = [
        name
        for name in dag.stage_order
        if _stage_phase_for(name, stage_statuses) not in TERMINAL_STAGE_PHASES
        and name not in stages_to_skip
    ]
    all_settled = len(remaining_non_terminal) == 0
    return FailurePolicyOutcome(
        stop_scheduling=False,
        stages_to_skip=stages_to_skip,
        termination_requests=(),
        workflow_should_fail=all_settled,
        workflow_failure_reason="StageFailed" if all_settled else None,
    )


def apply_failure_policy_to_statuses(
    dag: WorkflowDAG,
    failure_policy: FailurePolicy,
    stage_statuses: Mapping[str, StageStatus],
    *,
    now: datetime,
) -> tuple[dict[str, StageStatus], FailurePolicyOutcome]:
    """Return updated stage statuses with eligible stages transitioned to Skipped."""
    now_utc = ensure_utc_datetime(now, field_name="now")
    outcome = apply_failure_policy(dag, failure_policy, stage_statuses)
    updated: dict[str, StageStatus] = dict(stage_statuses)
    for stage_name, skip_reason in outcome.stages_to_skip.items():
        current = updated.get(stage_name, StageStatus())
        transition_stage_phase(current.phase, StagePhase.SKIPPED)
        updated[stage_name] = current.model_copy(
            update={
                "phase": StagePhase.SKIPPED,
                "reason": skip_reason,
                "finished_at": current.finished_at if current.finished_at is not None else now_utc,
                "next_retry_at": None,
            }
        )
    return updated, outcome


def summarize_workflow_counts(
    dag: WorkflowDAG,
    stage_statuses: Mapping[str, StageStatus],
) -> WorkflowCounts:
    """Count stage phases across all stages defined in `dag`."""
    active = 0
    succeeded = 0
    failed = 0
    skipped = 0
    retrying = 0
    pending = 0

    for name in dag.stage_order:
        phase = _stage_phase_for(name, stage_statuses)
        if phase == StagePhase.RUNNING:
            active += 1
        elif phase == StagePhase.SUCCEEDED:
            succeeded += 1
        elif phase == StagePhase.FAILED:
            failed += 1
        elif phase == StagePhase.SKIPPED:
            skipped += 1
        elif phase == StagePhase.RETRYING:
            retrying += 1
        else:
            pending += 1

    return WorkflowCounts(
        active_stages=active,
        succeeded_stages=succeeded,
        failed_stages=failed,
        skipped_stages=skipped,
        retrying_stages=retrying,
        pending_stages=pending,
    )


def derive_workflow_phase(
    spec: WorkflowSpec,
    dag: WorkflowDAG,
    stage_statuses: Mapping[str, StageStatus],
    *,
    current_phase: WorkflowPhase = WorkflowPhase.PENDING,
    deadline_exceeded: bool = False,
) -> WorkflowPhase:
    """Derive the next logical WorkflowPhase from persisted stage statuses and policy."""
    if current_phase in TERMINAL_WORKFLOW_PHASES:
        return current_phase

    if spec.suspend:
        return WorkflowPhase.SUSPENDED

    counts = summarize_workflow_counts(dag, stage_statuses)

    # Never claim a running Kubernetes Job stopped based only on a Python state transition.
    if counts.active_stages > 0:
        return WorkflowPhase.RUNNING

    if deadline_exceeded:
        return WorkflowPhase.FAILED

    outcome = apply_failure_policy(dag, spec.failure_policy, stage_statuses)
    if outcome.workflow_should_fail:
        return WorkflowPhase.FAILED

    total_stages = len(dag.stage_order)
    if (
        counts.failed_stages == 0
        and (counts.succeeded_stages + counts.skipped_stages) == total_stages
    ):
        return WorkflowPhase.SUCCEEDED

    has_started_work = (
        counts.succeeded_stages > 0
        or counts.failed_stages > 0
        or counts.retrying_stages > 0
        or counts.skipped_stages > 0
        or any(
            _stage_phase_for(name, stage_statuses)
            in {StagePhase.READY, StagePhase.WAITING_APPROVAL}
            for name in dag.stage_order
        )
    )
    if has_started_work or current_phase == WorkflowPhase.RUNNING:
        return WorkflowPhase.RUNNING

    return WorkflowPhase.PENDING


__all__ = [
    "LEGAL_STAGE_TRANSITIONS",
    "LEGAL_WORKFLOW_TRANSITIONS",
    "SKIPPABLE_STAGE_PHASES",
    "TERMINAL_STAGE_PHASES",
    "TERMINAL_WORKFLOW_PHASES",
    "FailurePolicyOutcome",
    "InvalidStateTransitionError",
    "StageTerminationRequest",
    "WorkflowCounts",
    "apply_failure_policy",
    "apply_failure_policy_to_statuses",
    "can_transition_stage",
    "can_transition_workflow",
    "derive_workflow_phase",
    "is_terminal_stage_phase",
    "is_terminal_workflow_phase",
    "summarize_workflow_counts",
    "transition_stage_phase",
    "transition_workflow_phase",
]
