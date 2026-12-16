"""Unit tests for domain enums."""

import pytest

from workloadpilot.domain.enums import FailurePolicy, PullPolicy, StagePhase, WorkflowPhase


@pytest.mark.unit
def test_workflow_phase_values() -> None:
    assert [p.value for p in WorkflowPhase] == [
        "Pending",
        "Running",
        "Succeeded",
        "Failed",
        "Suspended",
        "Cancelled",
    ]


@pytest.mark.unit
def test_stage_phase_values() -> None:
    assert [p.value for p in StagePhase] == [
        "Pending",
        "Ready",
        "Running",
        "Retrying",
        "WaitingApproval",
        "Succeeded",
        "Failed",
        "Skipped",
    ]


@pytest.mark.unit
def test_policy_enum_values() -> None:
    assert [p.value for p in FailurePolicy] == ["FailFast", "ContinueIndependent"]
    assert [p.value for p in PullPolicy] == ["IfNotPresent", "Always", "Never"]
