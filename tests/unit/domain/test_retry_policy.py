"""Deterministic unit tests for retry accounting, backoff, jitter, and deadlines."""

from datetime import UTC, datetime, timedelta, timezone

import pytest

from workloadpilot.domain import (
    DomainValidationError,
    InvalidStateTransitionError,
    RetryDecision,
    RetryPolicy,
    StagePhase,
    StageStatus,
    WorkflowDAG,
    WorkflowSpec,
    WorkflowStage,
    WorkflowStatus,
    begin_stage_attempt,
    complete_stage_attempt_succeeded,
    compute_attempt_duration,
    compute_backoff_seconds,
    ensure_utc_datetime,
    evaluate_deadlines,
    evaluate_retrying_stage,
    evaluate_stage_failure,
    evaluate_workflow_deadline,
    is_retry_backoff_elapsed,
    utc_now,
)


class _ManualClock:
    """Deterministic injectable UTC clock for time-dependent tests."""

    def __init__(self, initial: datetime) -> None:
        self.current = initial

    def __call__(self) -> datetime:
        return self.current

    def advance(self, seconds: int) -> datetime:
        self.current = self.current + timedelta(seconds=seconds)
        return self.current


@pytest.mark.unit
def test_utc_datetime_normalization_and_naive_rejection() -> None:
    now = utc_now()
    assert now.tzinfo == UTC

    ist = timezone(timedelta(hours=5, minutes=30))
    aware = datetime(2026, 12, 17, 15, 30, tzinfo=ist)
    normalized = ensure_utc_datetime(aware)
    assert normalized.tzinfo == UTC
    assert normalized == datetime(2026, 12, 17, 10, 0, tzinfo=UTC)

    naive = datetime(2026, 12, 17, 10, 0)
    with pytest.raises(DomainValidationError) as exc_info:
        ensure_utc_datetime(naive, field_name="test_dt")
    assert exc_info.value.code == "NAIVE_DATETIME"


@pytest.mark.unit
def test_begin_stage_attempt_enforces_ready_budget_deadlines_and_timestamps() -> None:
    t0 = datetime(2026, 12, 17, 10, 0, 0, tzinfo=UTC)
    clock = _ManualClock(t0)
    stage = WorkflowStage(
        name="extract",
        image="python:3.12-slim",
        retry_policy=RetryPolicy(max_retries=1, backoff_seconds=10),
        timeout_seconds=120,
    )
    spec = WorkflowSpec(stages=[stage], timeout_seconds=300)

    # Reject non-Ready stages
    with pytest.raises(InvalidStateTransitionError):
        begin_stage_attempt(stage, spec, StageStatus(phase=StagePhase.PENDING), job_name="j1")

    # Attempt 1 starts from Ready
    ready = StageStatus(phase=StagePhase.READY)
    running_1 = begin_stage_attempt(stage, spec, ready, job_name="wf-extract-1", clock=clock)
    assert running_1.phase == StagePhase.RUNNING
    assert running_1.attempts == 1
    assert running_1.started_at == t0
    assert running_1.attempt_started_at == t0
    assert running_1.attempt_finished_at is None
    assert running_1.next_retry_at is None
    assert running_1.finished_at is None
    assert running_1.current_job_name == "wf-extract-1"

    # Attempt 1 fails at t0 + 20s -> Retrying (next_retry_at = t0 + 30s)
    t_fail_1 = clock.advance(20)
    eval_1 = evaluate_stage_failure(
        stage,
        spec,
        running_1,
        exit_code=1,
        clock=clock,
        rng=lambda: 1.0 - 1e-9,
    )
    assert eval_1.decision == RetryDecision.RETRY_SCHEDULED
    retrying = eval_1.updated_status
    assert retrying.phase == StagePhase.RETRYING
    assert retrying.attempts == 1
    assert retrying.attempt_finished_at == t_fail_1
    assert retrying.finished_at is None
    assert retrying.next_retry_at is not None

    # During backoff (t0 + 25s), attempt duration must stay 20s (never include backoff!)
    clock.advance(5)
    assert compute_attempt_duration(retrying, clock=clock) == timedelta(seconds=20)
    assert is_retry_backoff_elapsed(retrying, clock=clock) is False

    # After backoff elapses (t0 + 35s), stage becomes Ready again
    clock.advance(10)
    promoted = evaluate_retrying_stage(stage, spec, retrying, clock=clock)
    assert promoted.phase == StagePhase.READY

    # Attempt 2 via begin_stage_attempt: attempts=2, clears attempt_finished_at & next_retry_at
    t_start_2 = clock.current
    running_2 = begin_stage_attempt(stage, spec, promoted, job_name="wf-extract-2", clock=clock)
    assert running_2.attempts == 2
    assert running_2.started_at == t0  # Preserves first stage start for stage deadline!
    assert running_2.attempt_started_at == t_start_2
    assert running_2.attempt_finished_at is None
    assert running_2.next_retry_at is None

    # Exhausted budget (attempts == 1 + max_retries == 2) cannot start attempt 3
    with pytest.raises(InvalidStateTransitionError) as budget_exc:
        begin_stage_attempt(
            stage,
            spec,
            StageStatus(phase=StagePhase.READY, attempts=2, started_at=t0),
            job_name="wf-extract-3",
            clock=clock,
        )
    assert budget_exc.value.code == "RETRY_BUDGET_EXHAUSTED"

    # Attempt 2 succeeds 15s later -> attempt_finished_at & finished_at recorded
    t_done = clock.advance(15)
    succeeded = complete_stage_attempt_succeeded(running_2, clock=clock)
    assert succeeded.phase == StagePhase.SUCCEEDED
    assert succeeded.attempts == 2
    assert succeeded.attempt_finished_at == t_done
    assert succeeded.finished_at == t_done
    assert succeeded.last_exit_code == 0
    assert compute_attempt_duration(succeeded) == timedelta(seconds=15)


@pytest.mark.unit
def test_compute_backoff_exponential_cap_and_deterministic_jitter() -> None:
    no_jitter = RetryPolicy(
        max_retries=5,
        backoff_seconds=10,
        max_backoff_seconds=60,
        backoff_multiplier=2.0,
        jitter=False,
    )
    assert compute_backoff_seconds(no_jitter, 1) == 10.0
    assert compute_backoff_seconds(no_jitter, 2) == 20.0
    assert compute_backoff_seconds(no_jitter, 3) == 40.0
    assert compute_backoff_seconds(no_jitter, 4) == 60.0  # capped
    assert compute_backoff_seconds(no_jitter, 5) == 60.0

    with_jitter = RetryPolicy(
        max_retries=3,
        backoff_seconds=10,
        max_backoff_seconds=25,
        backoff_multiplier=2.0,
        jitter=True,
    )
    # Attempt 2 raw=20 -> equal jitter in [10.0, 20.0]
    assert compute_backoff_seconds(with_jitter, 2, rng=lambda: 0.0) == 10.0
    assert compute_backoff_seconds(with_jitter, 2, rng=lambda: 0.5) == 15.0
    # Attempt 3 raw=40 capped at 25 -> equal jitter in [12.5, 25.0]
    assert compute_backoff_seconds(with_jitter, 3, rng=lambda: 0.0) == 12.5
    assert compute_backoff_seconds(with_jitter, 3, rng=lambda: 0.9999) <= 25.0

    with pytest.raises(DomainValidationError, match="attempt must be >= 1"):
        compute_backoff_seconds(no_jitter, 0)
    with pytest.raises(DomainValidationError) as rng_exc:
        compute_backoff_seconds(with_jitter, 1, rng=lambda: 1.0)
    assert rng_exc.value.code == "INVALID_RANDOM_SAMPLE"


@pytest.mark.unit
def test_retry_exhaustion_non_retryable_and_deadline_guard() -> None:
    t0 = datetime(2026, 12, 17, 10, 0, 0, tzinfo=UTC)
    stage = WorkflowStage(
        name="step",
        image="alpine",
        retry_policy=RetryPolicy(max_retries=2, backoff_seconds=30, jitter=False),
        timeout_seconds=50,
    )
    spec = WorkflowSpec(stages=[stage], timeout_seconds=100)

    # 1. Non-retryable failure skips retries immediately
    running = StageStatus(
        phase=StagePhase.RUNNING,
        attempts=1,
        started_at=t0,
        attempt_started_at=t0,
    )
    non_retry = evaluate_stage_failure(
        stage,
        spec,
        running,
        retryable=False,
        exit_code=127,
        now=t0 + timedelta(seconds=5),
    )
    assert non_retry.decision == RetryDecision.TERMINAL_FAILED
    assert non_retry.reason == "NonRetryableFailure"
    assert non_retry.updated_status.phase == StagePhase.FAILED
    assert non_retry.updated_status.finished_at == t0 + timedelta(seconds=5)

    # 2. Retry backoff (30s) at t0+25s would land at t0+55s >= stage deadline (t0+50s)
    near_deadline = evaluate_stage_failure(
        stage,
        spec,
        running,
        exit_code=1,
        now=t0 + timedelta(seconds=25),
    )
    assert near_deadline.decision == RetryDecision.TERMINAL_FAILED
    assert near_deadline.reason == "RetryWouldExceedDeadline"
    assert near_deadline.updated_status.phase == StagePhase.FAILED
    assert near_deadline.updated_status.next_retry_at is None

    # 3. Exhausted attempts -> RetryLimitExhausted
    exhausted_running = StageStatus(
        phase=StagePhase.RUNNING,
        attempts=3,  # 1 + max_retries=2
        started_at=t0,
        attempt_started_at=t0 + timedelta(seconds=10),
    )
    exhausted = evaluate_stage_failure(
        stage,
        spec,
        exhausted_running,
        exit_code=2,
        now=t0 + timedelta(seconds=15),
    )
    assert exhausted.decision == RetryDecision.TERMINAL_FAILED
    assert exhausted.reason == "RetryLimitExhausted"
    assert exhausted.remaining_attempts == 0


@pytest.mark.unit
def test_restart_recovery_from_persisted_json_and_deadline_expiration() -> None:
    t0 = datetime(2026, 12, 17, 10, 0, 0, tzinfo=UTC)
    stage = WorkflowStage(
        name="train",
        image="python:3.12-slim",
        retry_policy=RetryPolicy(max_retries=2, backoff_seconds=20, jitter=False),
        timeout_seconds=100,
    )
    spec = WorkflowSpec(stages=[stage], timeout_seconds=300)

    # Persist Retrying status across simulated operator restart via JSON round-trip
    persisted = StageStatus(
        phase=StagePhase.RETRYING,
        attempts=1,
        started_at=t0,
        attempt_started_at=t0,
        attempt_finished_at=t0 + timedelta(seconds=10),
        next_retry_at=t0 + timedelta(seconds=30),
    )
    raw_json = persisted.model_dump_json(by_alias=True, exclude_none=True)
    reloaded = StageStatus.model_validate_json(raw_json)

    # Before next_retry_at: stays Retrying
    assert (
        evaluate_retrying_stage(stage, spec, reloaded, now=t0 + timedelta(seconds=29)) == reloaded
    )

    # At next_retry_at: becomes Ready
    ready_again = evaluate_retrying_stage(stage, spec, reloaded, now=t0 + timedelta(seconds=30))
    assert ready_again.phase == StagePhase.READY

    # If stage deadline expired while waiting in Retrying: transitions Retrying -> Failed
    expired = evaluate_retrying_stage(stage, spec, reloaded, now=t0 + timedelta(seconds=105))
    assert expired.phase == StagePhase.FAILED
    assert expired.reason == "StageDeadlineExceeded"
    assert expired.finished_at == t0 + timedelta(seconds=105)
    assert expired.next_retry_at is None


@pytest.mark.unit
def test_workflow_deadline_separates_detection_prevention_and_termination() -> None:
    t0 = datetime(2026, 12, 17, 10, 0, 0, tzinfo=UTC)
    stages = [
        WorkflowStage(name="s-running", image="alpine"),
        WorkflowStage(name="s-retrying", image="alpine"),
        WorkflowStage(name="s-ready", image="alpine"),
        WorkflowStage(name="s-pending", image="alpine", depends_on=["s-running"]),
    ]
    spec = WorkflowSpec(stages=stages, timeout_seconds=60)
    dag = WorkflowDAG.from_stages(stages)
    wf_status = WorkflowStatus(started_at=t0)

    statuses = {
        "s-running": StageStatus(
            phase=StagePhase.RUNNING,
            attempts=1,
            current_job_name="wf-s-running-1",
            started_at=t0,
            attempt_started_at=t0,
        ),
        "s-retrying": StageStatus(
            phase=StagePhase.RETRYING,
            attempts=1,
            started_at=t0,
            attempt_started_at=t0,
            attempt_finished_at=t0 + timedelta(seconds=5),
            next_retry_at=t0 + timedelta(seconds=70),
        ),
        "s-ready": StageStatus(phase=StagePhase.READY),
        "s-pending": StageStatus(phase=StagePhase.PENDING),
    }

    # Before deadline: not exceeded
    before = evaluate_workflow_deadline(
        spec,
        dag,
        wf_status,
        statuses,
        now=t0 + timedelta(seconds=45),
    )
    assert before.deadline_exceeded is False
    assert before.remaining_seconds == 15.0
    assert before.stop_scheduling is False

    # Past deadline while s-running is active:
    # 1. Detects breach; 2. Prevents new attempts/retries; 3. Keeps Running stage active & emits
    # termination request; 4. Does NOT falsely mark workflow Failed until Running Job settles.
    exceeded = evaluate_workflow_deadline(
        spec,
        dag,
        wf_status,
        statuses,
        now=t0 + timedelta(seconds=61),
    )
    assert exceeded.deadline_exceeded is True
    assert exceeded.stop_scheduling is True
    assert exceeded.stages_to_skip == {
        "s-ready": "WorkflowDeadlineExceeded",
        "s-pending": "WorkflowDeadlineExceeded",
    }
    assert exceeded.retrying_stages_to_fail == ("s-retrying",)
    assert len(exceeded.termination_requests) == 1
    assert exceeded.termination_requests[0].stage_name == "s-running"
    assert exceeded.termination_requests[0].current_job_name == "wf-s-running-1"
    assert exceeded.workflow_should_fail is False

    # Attempting to start s-ready after deadline is refused
    with pytest.raises(InvalidStateTransitionError) as start_exc:
        begin_stage_attempt(
            stages[2],
            spec,
            statuses["s-ready"],
            job_name="wf-s-ready-1",
            workflow_status=wf_status,
            now=t0 + timedelta(seconds=61),
        )
    assert start_exc.value.code == "DEADLINE_EXCEEDED"

    # Once active Running Job settles, workflow_should_fail becomes True
    settled_statuses = {
        "s-running": StageStatus(
            phase=StagePhase.FAILED, attempts=1, finished_at=t0 + timedelta(62)
        ),
        "s-retrying": StageStatus(
            phase=StagePhase.FAILED, attempts=1, finished_at=t0 + timedelta(61)
        ),
        "s-ready": StageStatus(phase=StagePhase.SKIPPED, finished_at=t0 + timedelta(61)),
        "s-pending": StageStatus(phase=StagePhase.SKIPPED, finished_at=t0 + timedelta(61)),
    }
    settled = evaluate_workflow_deadline(
        spec,
        dag,
        wf_status,
        settled_statuses,
        now=t0 + timedelta(seconds=62),
    )
    assert settled.workflow_should_fail is True
    assert settled.termination_requests == ()


@pytest.mark.unit
def test_attempt_duration_live_none_and_legacy_fallback() -> None:
    t0 = datetime(2026, 12, 17, 10, 0, 0, tzinfo=UTC)
    assert compute_attempt_duration(StageStatus(phase=StagePhase.PENDING)) is None

    running = StageStatus(
        phase=StagePhase.RUNNING,
        attempts=1,
        started_at=t0,
        attempt_started_at=t0,
    )
    assert compute_attempt_duration(running, now=t0 + timedelta(seconds=12)) == timedelta(
        seconds=12
    )

    legacy_done = StageStatus(
        phase=StagePhase.SUCCEEDED,
        attempts=1,
        started_at=t0,
        attempt_started_at=t0,
        finished_at=t0 + timedelta(seconds=18),
    )
    assert compute_attempt_duration(legacy_done) == timedelta(seconds=18)

    # evaluate_deadlines returns None when neither workflow nor stage started_at is set
    stage = WorkflowStage(name="s", image="alpine")
    spec = WorkflowSpec(stages=[stage])
    dl = evaluate_deadlines(stage=stage, spec=spec, stage_status=StageStatus(), now=t0)
    assert dl.exceeded is False
    assert dl.effective_deadline is None
    assert dl.remaining_seconds is None


@pytest.mark.unit
def test_running_stage_with_zero_attempts_rejected_by_completion_and_failure() -> None:
    t0 = datetime(2026, 12, 17, 10, 0, 0, tzinfo=UTC)
    stage = WorkflowStage(
        name="s",
        image="alpine",
        retry_policy=RetryPolicy(max_retries=2),
    )
    spec = WorkflowSpec(stages=[stage])
    inconsistent_running = StageStatus(phase=StagePhase.RUNNING, attempts=0)

    with pytest.raises(InvalidStateTransitionError) as fail_exc:
        evaluate_stage_failure(stage, spec, inconsistent_running, now=t0)
    assert fail_exc.value.code == "INVALID_ATTEMPT_STATE"

    with pytest.raises(InvalidStateTransitionError) as succ_exc:
        complete_stage_attempt_succeeded(inconsistent_running, now=t0)
    assert succ_exc.value.code == "INVALID_ATTEMPT_STATE"
