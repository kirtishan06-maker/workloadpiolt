"""Deterministic unit tests for workflow/stage state machines and failure policies."""

from datetime import UTC, datetime, timedelta, timezone

import pytest

from workloadpilot.domain import (
    LEGAL_STAGE_TRANSITIONS,
    LEGAL_WORKFLOW_TRANSITIONS,
    TERMINAL_STAGE_PHASES,
    TERMINAL_WORKFLOW_PHASES,
    DomainValidationError,
    FailurePolicy,
    InvalidStateTransitionError,
    StagePhase,
    StageStatus,
    WorkflowDAG,
    WorkflowPhase,
    WorkflowSpec,
    WorkflowStage,
    apply_failure_policy,
    apply_failure_policy_to_statuses,
    can_transition_stage,
    can_transition_workflow,
    derive_workflow_phase,
    is_terminal_stage_phase,
    is_terminal_workflow_phase,
    summarize_workflow_counts,
    transition_stage_phase,
    transition_workflow_phase,
)


@pytest.mark.unit
def test_transition_tables_cover_every_enum_value() -> None:
    assert set(LEGAL_WORKFLOW_TRANSITIONS.keys()) == set(WorkflowPhase)
    assert set(LEGAL_STAGE_TRANSITIONS.keys()) == set(StagePhase)

    for wf_phase in TERMINAL_WORKFLOW_PHASES:
        assert is_terminal_workflow_phase(wf_phase) is True
        assert LEGAL_WORKFLOW_TRANSITIONS[wf_phase] == frozenset()

    for st_phase in TERMINAL_STAGE_PHASES:
        assert is_terminal_stage_phase(st_phase) is True
        assert LEGAL_STAGE_TRANSITIONS[st_phase] == frozenset()


@pytest.mark.unit
def test_workflow_phase_legal_and_illegal_transitions_matrix() -> None:
    for current in WorkflowPhase:
        allowed = LEGAL_WORKFLOW_TRANSITIONS[current]
        for target in WorkflowPhase:
            if target in allowed:
                assert can_transition_workflow(current, target) is True
                assert transition_workflow_phase(current, target) == target
            else:
                assert can_transition_workflow(current, target) is False
                with pytest.raises(InvalidStateTransitionError) as exc_info:
                    transition_workflow_phase(current, target)
                assert exc_info.value.code == "INVALID_STATE_TRANSITION"


@pytest.mark.unit
def test_stage_phase_legal_and_illegal_transitions_and_running_guard() -> None:
    for current in StagePhase:
        allowed = LEGAL_STAGE_TRANSITIONS[current]
        for target in StagePhase:
            if target in allowed:
                assert can_transition_stage(current, target) is True
                if current == StagePhase.READY and target == StagePhase.RUNNING:
                    with pytest.raises(InvalidStateTransitionError) as guard_exc:
                        transition_stage_phase(current, target)
                    assert guard_exc.value.code == "USE_BEGIN_STAGE_ATTEMPT"
                else:
                    assert transition_stage_phase(current, target) == target
            else:
                assert can_transition_stage(current, target) is False
                with pytest.raises(InvalidStateTransitionError) as exc_info:
                    transition_stage_phase(current, target)
                assert exc_info.value.code == "INVALID_STATE_TRANSITION"

    # Running stages must never transition directly to Skipped
    assert can_transition_stage(StagePhase.RUNNING, StagePhase.SKIPPED) is False


@pytest.mark.unit
def test_fail_fast_skips_unstarted_never_skips_running_and_waits_to_settle() -> None:
    spec = WorkflowSpec(
        failure_policy=FailurePolicy.FAIL_FAST,
        stages=[
            WorkflowStage(name="s-failed", image="alpine"),
            WorkflowStage(name="s-running", image="alpine"),
            WorkflowStage(name="s-ready", image="alpine"),
            WorkflowStage(name="s-waiting", image="alpine"),
            WorkflowStage(name="s-retrying", image="alpine"),
            WorkflowStage(name="s-pending", image="alpine", depends_on=["s-running"]),
            WorkflowStage(name="s-done", image="alpine"),
        ],
    )
    dag = WorkflowDAG.from_stages(spec.stages)
    now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)

    statuses = {
        "s-failed": StageStatus(phase=StagePhase.FAILED, attempts=1, finished_at=now),
        "s-running": StageStatus(
            phase=StagePhase.RUNNING,
            attempts=1,
            current_job_name="wf-s-running-1",
            started_at=now,
            attempt_started_at=now,
        ),
        "s-ready": StageStatus(phase=StagePhase.READY),
        "s-waiting": StageStatus(phase=StagePhase.WAITING_APPROVAL),
        "s-retrying": StageStatus(phase=StagePhase.RETRYING, attempts=1, next_retry_at=now),
        "s-pending": StageStatus(phase=StagePhase.PENDING),
        "s-done": StageStatus(phase=StagePhase.SUCCEEDED, attempts=1, finished_at=now),
    }

    updated, outcome = apply_failure_policy_to_statuses(
        dag,
        FailurePolicy.FAIL_FAST,
        statuses,
        now=now,
    )
    assert outcome.stop_scheduling is True
    assert outcome.workflow_should_fail is False
    assert outcome.workflow_failure_reason == "WorkflowFailFast"
    assert set(outcome.stages_to_skip.keys()) == {
        "s-ready",
        "s-waiting",
        "s-retrying",
        "s-pending",
    }
    assert len(outcome.termination_requests) == 1
    assert outcome.termination_requests[0].stage_name == "s-running"
    assert outcome.termination_requests[0].current_job_name == "wf-s-running-1"

    # Running stage remains Running; Succeeded remains Succeeded
    assert updated["s-running"].phase == StagePhase.RUNNING
    assert updated["s-done"].phase == StagePhase.SUCCEEDED
    for skipped_name in ("s-ready", "s-waiting", "s-retrying", "s-pending"):
        assert updated[skipped_name].phase == StagePhase.SKIPPED
        assert updated[skipped_name].reason == "WorkflowFailFast"
        assert updated[skipped_name].next_retry_at is None
        assert updated[skipped_name].finished_at == now

    # While s-running is still active, workflow stays RUNNING
    assert (
        derive_workflow_phase(spec, dag, updated, current_phase=WorkflowPhase.RUNNING)
        == WorkflowPhase.RUNNING
    )

    # Once s-running finishes, workflow settles to FAILED
    updated["s-running"] = StageStatus(phase=StagePhase.SUCCEEDED, attempts=1, finished_at=now)
    final_outcome = apply_failure_policy(dag, FailurePolicy.FAIL_FAST, updated)
    assert final_outcome.workflow_should_fail is True
    assert (
        derive_workflow_phase(spec, dag, updated, current_phase=WorkflowPhase.RUNNING)
        == WorkflowPhase.FAILED
    )


@pytest.mark.unit
def test_continue_independent_skips_only_descendants_and_lets_unrelated_finish() -> None:
    # Branch A: a1 (failed) -> a2 (pending) -> a3 (pending)
    # Branch B: b1 (running) -> b2 (pending)
    spec = WorkflowSpec(
        failure_policy=FailurePolicy.CONTINUE_INDEPENDENT,
        stages=[
            WorkflowStage(name="a1", image="alpine"),
            WorkflowStage(name="a2", image="alpine", depends_on=["a1"]),
            WorkflowStage(name="a3", image="alpine", depends_on=["a2"]),
            WorkflowStage(name="b1", image="alpine"),
            WorkflowStage(name="b2", image="alpine", depends_on=["b1"]),
        ],
    )
    dag = WorkflowDAG.from_stages(spec.stages)
    now = datetime(2026, 12, 17, 12, 5, tzinfo=UTC)

    statuses = {
        "a1": StageStatus(phase=StagePhase.FAILED, attempts=1, finished_at=now),
        "a2": StageStatus(phase=StagePhase.PENDING),
        "a3": StageStatus(phase=StagePhase.PENDING),
        "b1": StageStatus(phase=StagePhase.RUNNING, attempts=1, started_at=now),
        "b2": StageStatus(phase=StagePhase.PENDING),
    }

    updated, outcome = apply_failure_policy_to_statuses(
        dag,
        FailurePolicy.CONTINUE_INDEPENDENT,
        statuses,
        now=now,
    )
    assert outcome.stop_scheduling is False
    assert outcome.termination_requests == ()
    assert set(outcome.stages_to_skip.keys()) == {"a2", "a3"}
    assert updated["a2"].phase == StagePhase.SKIPPED
    assert updated["a3"].phase == StagePhase.SKIPPED
    assert updated["b1"].phase == StagePhase.RUNNING
    assert updated["b2"].phase == StagePhase.PENDING
    assert outcome.workflow_should_fail is False
    assert (
        derive_workflow_phase(spec, dag, updated, current_phase=WorkflowPhase.RUNNING)
        == WorkflowPhase.RUNNING
    )

    # Complete unrelated branch b1 -> b2
    updated["b1"] = StageStatus(phase=StagePhase.SUCCEEDED, attempts=1, finished_at=now)
    updated["b2"] = StageStatus(phase=StagePhase.SUCCEEDED, attempts=1, finished_at=now)
    counts = summarize_workflow_counts(dag, updated)
    assert counts.active_stages == 0
    assert counts.succeeded_stages == 2
    assert counts.failed_stages == 1
    assert counts.skipped_stages == 2
    assert (
        derive_workflow_phase(spec, dag, updated, current_phase=WorkflowPhase.RUNNING)
        == WorkflowPhase.FAILED
    )


@pytest.mark.unit
def test_derive_workflow_phase_pending_succeeded_suspended_and_terminal() -> None:
    spec = WorkflowSpec(stages=[WorkflowStage(name="s1", image="alpine")])
    dag = WorkflowDAG.from_stages(spec.stages)

    # Initial pending
    assert derive_workflow_phase(spec, dag, {}) == WorkflowPhase.PENDING

    # All succeeded
    assert (
        derive_workflow_phase(
            spec,
            dag,
            {"s1": StageStatus(phase=StagePhase.SUCCEEDED, attempts=1)},
            current_phase=WorkflowPhase.RUNNING,
        )
        == WorkflowPhase.SUCCEEDED
    )

    # Suspend overrides non-terminal
    suspended_spec = WorkflowSpec(suspend=True, stages=[WorkflowStage(name="s1", image="alpine")])
    assert (
        derive_workflow_phase(suspended_spec, dag, {}, current_phase=WorkflowPhase.RUNNING)
        == WorkflowPhase.SUSPENDED
    )

    # Terminal phase remains sticky
    assert (
        derive_workflow_phase(
            spec,
            dag,
            {},
            current_phase=WorkflowPhase.CANCELLED,
        )
        == WorkflowPhase.CANCELLED
    )

    # No-op failure policy when nothing failed
    no_fail = apply_failure_policy(dag, FailurePolicy.FAIL_FAST, {})
    assert no_fail.stop_scheduling is False
    assert no_fail.workflow_should_fail is False


@pytest.mark.unit
def test_apply_failure_policy_to_statuses_validates_and_normalizes_utc_now() -> None:
    spec = WorkflowSpec(
        failure_policy=FailurePolicy.FAIL_FAST,
        stages=[
            WorkflowStage(name="s1", image="alpine"),
            WorkflowStage(name="s2", image="alpine"),
        ],
    )
    dag = WorkflowDAG.from_stages(spec.stages)
    statuses = {
        "s1": StageStatus(phase=StagePhase.FAILED, attempts=1),
        "s2": StageStatus(phase=StagePhase.PENDING),
    }

    with pytest.raises(DomainValidationError) as exc_info:
        apply_failure_policy_to_statuses(
            dag,
            FailurePolicy.FAIL_FAST,
            statuses,
            now=datetime(2026, 12, 17, 12, 0),
        )
    assert exc_info.value.code == "NAIVE_DATETIME"

    plus_two = timezone(timedelta(hours=2))
    updated, _ = apply_failure_policy_to_statuses(
        dag,
        FailurePolicy.FAIL_FAST,
        statuses,
        now=datetime(2026, 12, 17, 14, 0, tzinfo=plus_two),
    )
    assert updated["s2"].finished_at == datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    assert updated["s2"].finished_at is not None
    assert updated["s2"].finished_at.tzinfo == UTC
