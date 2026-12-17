"""Deterministic retry eligibility, bounded exponential backoff, and deadline engine."""

from __future__ import annotations

import math
import random
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from workloadpilot.domain.dag import WorkflowDAG
from workloadpilot.domain.enums import StagePhase
from workloadpilot.domain.models import (
    RetryPolicy,
    StageStatus,
    WorkflowSpec,
    WorkflowStage,
    WorkflowStatus,
)
from workloadpilot.domain.policies import (
    resolve_effective_retry_policy,
    resolve_effective_stage_timeout,
    resolve_effective_workflow_timeout,
)
from workloadpilot.domain.state_machine import (
    InvalidStateTransitionError,
    StageTerminationRequest,
    transition_stage_phase,
)
from workloadpilot.domain.validation import DomainValidationError, ensure_utc_datetime

Clock = Callable[[], datetime]
RandomSource = Callable[[], float]


def utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""
    return datetime.now(UTC)


class DeadlineStatus(BaseModel):
    """Result of evaluating workflow and stage deadlines at a point in time."""

    model_config = ConfigDict(frozen=True)

    workflow_deadline: datetime | None = None
    stage_deadline: datetime | None = None
    effective_deadline: datetime | None = None
    workflow_exceeded: bool = False
    stage_exceeded: bool = False
    exceeded: bool = False
    reason: str | None = None
    remaining_seconds: float | None = None


class WorkflowDeadlineOutcome(BaseModel):
    """Separated detection, prevention, logical failure, and termination request decisions."""

    model_config = ConfigDict(frozen=True)

    deadline_exceeded: bool
    workflow_deadline: datetime | None = None
    remaining_seconds: float | None = None
    stop_scheduling: bool
    stages_to_skip: dict[str, str]
    retrying_stages_to_fail: tuple[str, ...]
    termination_requests: tuple[StageTerminationRequest, ...]
    workflow_should_fail: bool
    logical_failure_reason: str | None = None


class RetryDecision(StrEnum):
    """Outcome of evaluating a failed stage attempt against retry and deadline policies."""

    RETRY_SCHEDULED = "RetryScheduled"
    TERMINAL_FAILED = "TerminalFailed"


class RetryEvaluation(BaseModel):
    """Structured result of evaluating a failed attempt for retry or terminal failure."""

    model_config = ConfigDict(frozen=True)

    decision: RetryDecision
    updated_status: StageStatus
    delay_seconds: float | None = None
    next_retry_at: datetime | None = None
    reason: str
    remaining_attempts: int


def compute_workflow_deadline(
    spec: WorkflowSpec,
    workflow_status: WorkflowStatus | None,
) -> datetime | None:
    """Compute the workflow wall-clock deadline from persisted WorkflowStatus.started_at."""
    if workflow_status is None or workflow_status.started_at is None:
        return None
    started = ensure_utc_datetime(
        workflow_status.started_at,
        field_name="workflow_status.started_at",
    )
    timeout_seconds = resolve_effective_workflow_timeout(spec).value
    return started + timedelta(seconds=timeout_seconds)


def compute_stage_deadline(
    stage: WorkflowStage,
    spec: WorkflowSpec,
    stage_status: StageStatus,
) -> datetime | None:
    """Compute the overall stage deadline from persisted StageStatus.started_at."""
    if stage_status.started_at is None:
        return None
    started = ensure_utc_datetime(
        stage_status.started_at,
        field_name="stage_status.started_at",
    )
    timeout_seconds = resolve_effective_stage_timeout(stage, spec).value
    return started + timedelta(seconds=timeout_seconds)


def compute_effective_deadline(
    *,
    workflow_deadline: datetime | None,
    stage_deadline: datetime | None,
) -> datetime | None:
    """Return the earliest active deadline among workflow and stage deadlines."""
    if workflow_deadline is not None and stage_deadline is not None:
        return min(workflow_deadline, stage_deadline)
    return workflow_deadline if workflow_deadline is not None else stage_deadline


def evaluate_deadlines(
    *,
    stage: WorkflowStage,
    spec: WorkflowSpec,
    stage_status: StageStatus,
    workflow_status: WorkflowStatus | None = None,
    now: datetime | None = None,
    clock: Clock = utc_now,
) -> DeadlineStatus:
    """Detect whether workflow or stage deadlines have expired at `now`."""
    now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
    wf_deadline = compute_workflow_deadline(spec, workflow_status)
    st_deadline = compute_stage_deadline(stage, spec, stage_status)
    effective = compute_effective_deadline(
        workflow_deadline=wf_deadline,
        stage_deadline=st_deadline,
    )

    wf_exceeded = wf_deadline is not None and now_utc >= wf_deadline
    st_exceeded = st_deadline is not None and now_utc >= st_deadline
    exceeded = wf_exceeded or st_exceeded

    reason: str | None = None
    if wf_exceeded:
        reason = "WorkflowDeadlineExceeded"
    elif st_exceeded:
        reason = "StageDeadlineExceeded"

    remaining_seconds: float | None = None
    if effective is not None:
        remaining_seconds = max(0.0, (effective - now_utc).total_seconds())

    return DeadlineStatus(
        workflow_deadline=wf_deadline,
        stage_deadline=st_deadline,
        effective_deadline=effective,
        workflow_exceeded=wf_exceeded,
        stage_exceeded=st_exceeded,
        exceeded=exceeded,
        reason=reason,
        remaining_seconds=remaining_seconds,
    )


def evaluate_workflow_deadline(
    spec: WorkflowSpec,
    dag: WorkflowDAG,
    workflow_status: WorkflowStatus | None,
    stage_statuses: Mapping[str, StageStatus],
    *,
    now: datetime | None = None,
    clock: Clock = utc_now,
) -> WorkflowDeadlineOutcome:
    """Evaluate workflow deadline, separating detection, retry prevention, and termination.

    Never marks a `Running` Kubernetes Job as stopped based solely on a Python transition:
    active stages stay `Running` and emit `StageTerminationRequest` items for M06/M07.
    """
    now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
    wf_deadline = compute_workflow_deadline(spec, workflow_status)
    if wf_deadline is None:
        return WorkflowDeadlineOutcome(
            deadline_exceeded=False,
            workflow_deadline=None,
            remaining_seconds=None,
            stop_scheduling=False,
            stages_to_skip={},
            retrying_stages_to_fail=(),
            termination_requests=(),
            workflow_should_fail=False,
            logical_failure_reason=None,
        )

    remaining = max(0.0, (wf_deadline - now_utc).total_seconds())
    if now_utc < wf_deadline:
        return WorkflowDeadlineOutcome(
            deadline_exceeded=False,
            workflow_deadline=wf_deadline,
            remaining_seconds=remaining,
            stop_scheduling=False,
            stages_to_skip={},
            retrying_stages_to_fail=(),
            termination_requests=(),
            workflow_should_fail=False,
            logical_failure_reason=None,
        )

    stages_to_skip: dict[str, str] = {}
    retrying_to_fail: list[str] = []
    termination_requests: list[StageTerminationRequest] = []

    for name in dag.stage_order:
        status = stage_statuses.get(name)
        phase = status.phase if status is not None else StagePhase.PENDING
        if phase in {StagePhase.PENDING, StagePhase.READY, StagePhase.WAITING_APPROVAL}:
            stages_to_skip[name] = "WorkflowDeadlineExceeded"
        elif phase == StagePhase.RETRYING:
            retrying_to_fail.append(name)
        elif phase == StagePhase.RUNNING:
            termination_requests.append(
                StageTerminationRequest(
                    stage_name=name,
                    current_job_name=status.current_job_name if status is not None else None,
                    reason="WorkflowDeadlineExceeded",
                )
            )

    return WorkflowDeadlineOutcome(
        deadline_exceeded=True,
        workflow_deadline=wf_deadline,
        remaining_seconds=0.0,
        stop_scheduling=True,
        stages_to_skip=stages_to_skip,
        retrying_stages_to_fail=tuple(retrying_to_fail),
        termination_requests=tuple(termination_requests),
        workflow_should_fail=len(termination_requests) == 0,
        logical_failure_reason="WorkflowDeadlineExceeded",
    )


def compute_attempt_duration(
    stage_status: StageStatus,
    *,
    now: datetime | None = None,
    clock: Clock = utc_now,
) -> timedelta | None:
    """Compute elapsed execution time of the latest attempt, excluding retry backoff."""
    if stage_status.attempt_started_at is None:
        return None
    attempt_start = ensure_utc_datetime(
        stage_status.attempt_started_at,
        field_name="stage_status.attempt_started_at",
    )
    if stage_status.attempt_finished_at is not None:
        attempt_end = ensure_utc_datetime(
            stage_status.attempt_finished_at,
            field_name="stage_status.attempt_finished_at",
        )
        return max(timedelta(0), attempt_end - attempt_start)
    if stage_status.phase == StagePhase.RUNNING:
        now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
        return max(timedelta(0), now_utc - attempt_start)
    if stage_status.finished_at is not None:
        finished = ensure_utc_datetime(
            stage_status.finished_at,
            field_name="stage_status.finished_at",
        )
        return max(timedelta(0), finished - attempt_start)
    return None


def compute_backoff_seconds(
    policy: RetryPolicy,
    attempt: int,
    *,
    rng: RandomSource = random.random,
) -> float:
    """Compute bounded exponential backoff (with optional equal jitter) in seconds."""
    if attempt < 1:
        raise DomainValidationError("attempt must be >= 1", code="INVALID_ATTEMPT")

    raw_delay = float(policy.backoff_seconds) * (policy.backoff_multiplier ** (attempt - 1))
    capped_delay = min(float(policy.max_backoff_seconds), raw_delay)
    if not policy.jitter:
        return capped_delay

    sample = rng()
    if not math.isfinite(sample) or sample < 0.0 or sample >= 1.0:
        raise DomainValidationError(
            "rng() must return a finite float in [0.0, 1.0)",
            code="INVALID_RANDOM_SAMPLE",
        )
    # Bounded equal jitter: [0.5 * capped_delay, capped_delay], never exceeding max_backoff_seconds.
    return capped_delay * (0.5 + 0.5 * sample)


def begin_stage_attempt(
    stage: WorkflowStage,
    spec: WorkflowSpec,
    stage_status: StageStatus,
    *,
    job_name: str,
    workflow_status: WorkflowStatus | None = None,
    now: datetime | None = None,
    clock: Clock = utc_now,
) -> StageStatus:
    """Controlled transition Ready -> Running enforcing retry budget, deadlines, and timestamps."""
    if stage_status.phase != StagePhase.READY:
        raise InvalidStateTransitionError(
            f"begin_stage_attempt requires Ready phase, got {stage_status.phase.value}"
        )

    now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
    effective_retry = resolve_effective_retry_policy(stage, spec).policy
    max_attempts = 1 + effective_retry.max_retries
    if stage_status.attempts >= max_attempts:
        raise InvalidStateTransitionError(
            f"stage '{stage.name}' exhausted retry budget ({stage_status.attempts}/{max_attempts})",
            code="RETRY_BUDGET_EXHAUSTED",
        )

    deadlines = evaluate_deadlines(
        stage=stage,
        spec=spec,
        stage_status=stage_status,
        workflow_status=workflow_status,
        now=now_utc,
    )
    if deadlines.exceeded:
        raise InvalidStateTransitionError(
            f"cannot start attempt for stage '{stage.name}': {deadlines.reason}",
            code="DEADLINE_EXCEEDED",
        )

    stage_started_at = (
        ensure_utc_datetime(stage_status.started_at, field_name="stage_status.started_at")
        if stage_status.started_at is not None
        else now_utc
    )

    return stage_status.model_copy(
        update={
            "phase": StagePhase.RUNNING,
            "attempts": stage_status.attempts + 1,
            "current_job_name": job_name,
            "started_at": stage_started_at,
            "attempt_started_at": now_utc,
            "attempt_finished_at": None,
            "next_retry_at": None,
            "finished_at": None,
            "reason": None,
            "message": None,
            "last_exit_code": None,
        }
    )


def _require_valid_running_attempt(stage_status: StageStatus, *, caller: str) -> None:
    """Ensure a stage is in Running phase with at least one started attempt."""
    if stage_status.phase != StagePhase.RUNNING:
        raise InvalidStateTransitionError(
            f"{caller} requires Running phase, got {stage_status.phase.value}"
        )
    if stage_status.attempts < 1:
        raise InvalidStateTransitionError(
            f"{caller} requires Running stage with attempts >= 1, got {stage_status.attempts}",
            code="INVALID_ATTEMPT_STATE",
        )


def complete_stage_attempt_succeeded(
    stage_status: StageStatus,
    *,
    reason: str = "JobSucceeded",
    message: str | None = None,
    now: datetime | None = None,
    clock: Clock = utc_now,
) -> StageStatus:
    """Transition a Running stage to Succeeded while persisting attempt and stage completion."""
    _require_valid_running_attempt(stage_status, caller="complete_stage_attempt_succeeded")
    transition_stage_phase(stage_status.phase, StagePhase.SUCCEEDED)
    now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
    return stage_status.model_copy(
        update={
            "phase": StagePhase.SUCCEEDED,
            "reason": reason,
            "message": message,
            "attempt_finished_at": now_utc,
            "finished_at": now_utc,
            "next_retry_at": None,
            "last_exit_code": 0,
        }
    )


def _build_terminal_failure(
    stage_status: StageStatus,
    *,
    now_utc: datetime,
    reason: str,
    message: str | None,
    exit_code: int | None,
    remaining_attempts: int,
    delay_seconds: float | None = None,
) -> RetryEvaluation:
    """Build a terminal FAILED RetryEvaluation persisting attempt and stage end timestamps."""
    updated = stage_status.model_copy(
        update={
            "phase": StagePhase.FAILED,
            "reason": reason,
            "message": message,
            "attempt_finished_at": now_utc,
            "finished_at": now_utc,
            "next_retry_at": None,
            "last_exit_code": exit_code,
        }
    )
    return RetryEvaluation(
        decision=RetryDecision.TERMINAL_FAILED,
        updated_status=updated,
        delay_seconds=delay_seconds,
        reason=reason,
        remaining_attempts=remaining_attempts,
    )


def evaluate_stage_failure(
    stage: WorkflowStage,
    spec: WorkflowSpec,
    stage_status: StageStatus,
    *,
    exit_code: int | None = None,
    reason: str = "JobFailed",
    message: str | None = None,
    retryable: bool = True,
    workflow_status: WorkflowStatus | None = None,
    now: datetime | None = None,
    clock: Clock = utc_now,
    rng: RandomSource = random.random,
) -> RetryEvaluation:
    """Evaluate a failed Running attempt for bounded retry scheduling or terminal failure."""
    _require_valid_running_attempt(stage_status, caller="evaluate_stage_failure")

    now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
    policy = resolve_effective_retry_policy(stage, spec).policy
    max_attempts = 1 + policy.max_retries
    remaining_attempts = max(0, max_attempts - stage_status.attempts)

    deadlines = evaluate_deadlines(
        stage=stage,
        spec=spec,
        stage_status=stage_status,
        workflow_status=workflow_status,
        now=now_utc,
    )

    if deadlines.exceeded:
        return _build_terminal_failure(
            stage_status,
            now_utc=now_utc,
            reason=deadlines.reason or "DeadlineExceeded",
            message=message,
            exit_code=exit_code,
            remaining_attempts=remaining_attempts,
        )

    if not retryable:
        terminal_reason = reason if reason != "JobFailed" else "NonRetryableFailure"
        return _build_terminal_failure(
            stage_status,
            now_utc=now_utc,
            reason=terminal_reason,
            message=message,
            exit_code=exit_code,
            remaining_attempts=remaining_attempts,
        )

    if remaining_attempts <= 0:
        return _build_terminal_failure(
            stage_status,
            now_utc=now_utc,
            reason="RetryLimitExhausted",
            message=message,
            exit_code=exit_code,
            remaining_attempts=0,
        )

    delay_seconds = compute_backoff_seconds(policy, stage_status.attempts, rng=rng)
    candidate_retry_at = now_utc + timedelta(seconds=delay_seconds)

    if (
        deadlines.effective_deadline is not None
        and candidate_retry_at >= deadlines.effective_deadline
    ):
        return _build_terminal_failure(
            stage_status,
            now_utc=now_utc,
            reason="RetryWouldExceedDeadline",
            message=message,
            exit_code=exit_code,
            remaining_attempts=remaining_attempts,
            delay_seconds=delay_seconds,
        )

    transition_stage_phase(stage_status.phase, StagePhase.RETRYING)
    updated = stage_status.model_copy(
        update={
            "phase": StagePhase.RETRYING,
            "reason": reason,
            "message": message,
            "attempt_finished_at": now_utc,
            "finished_at": None,
            "next_retry_at": candidate_retry_at,
            "last_exit_code": exit_code,
        }
    )
    return RetryEvaluation(
        decision=RetryDecision.RETRY_SCHEDULED,
        updated_status=updated,
        delay_seconds=delay_seconds,
        next_retry_at=candidate_retry_at,
        reason=reason,
        remaining_attempts=remaining_attempts,
    )


def is_retry_backoff_elapsed(
    stage_status: StageStatus,
    *,
    now: datetime | None = None,
    clock: Clock = utc_now,
) -> bool:
    """Return True iff a Retrying stage has reached its persisted `next_retry_at` UTC time."""
    if stage_status.phase != StagePhase.RETRYING or stage_status.next_retry_at is None:
        return False
    now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
    next_retry = ensure_utc_datetime(
        stage_status.next_retry_at,
        field_name="stage_status.next_retry_at",
    )
    return now_utc >= next_retry


def evaluate_retrying_stage(
    stage: WorkflowStage,
    spec: WorkflowSpec,
    stage_status: StageStatus,
    *,
    workflow_status: WorkflowStatus | None = None,
    now: datetime | None = None,
    clock: Clock = utc_now,
) -> StageStatus:
    """Re-evaluate a Retrying stage from persisted timestamps (restart-safe)."""
    if stage_status.phase != StagePhase.RETRYING:
        raise InvalidStateTransitionError(
            f"evaluate_retrying_stage requires Retrying phase, got {stage_status.phase.value}"
        )

    now_utc = ensure_utc_datetime(now if now is not None else clock(), field_name="now")
    deadlines = evaluate_deadlines(
        stage=stage,
        spec=spec,
        stage_status=stage_status,
        workflow_status=workflow_status,
        now=now_utc,
    )
    if deadlines.exceeded:
        transition_stage_phase(stage_status.phase, StagePhase.FAILED)
        return stage_status.model_copy(
            update={
                "phase": StagePhase.FAILED,
                "reason": deadlines.reason or "DeadlineExceeded",
                "finished_at": now_utc,
                "next_retry_at": None,
            }
        )

    if is_retry_backoff_elapsed(stage_status, now=now_utc):
        transition_stage_phase(stage_status.phase, StagePhase.READY)
        return stage_status.model_copy(
            update={
                "phase": StagePhase.READY,
            }
        )

    return stage_status


__all__ = [
    "Clock",
    "DeadlineStatus",
    "RandomSource",
    "RetryDecision",
    "RetryEvaluation",
    "WorkflowDeadlineOutcome",
    "begin_stage_attempt",
    "complete_stage_attempt_succeeded",
    "compute_attempt_duration",
    "compute_backoff_seconds",
    "compute_effective_deadline",
    "compute_stage_deadline",
    "compute_workflow_deadline",
    "ensure_utc_datetime",
    "evaluate_deadlines",
    "evaluate_retrying_stage",
    "evaluate_stage_failure",
    "evaluate_workflow_deadline",
    "is_retry_backoff_elapsed",
    "utc_now",
]
