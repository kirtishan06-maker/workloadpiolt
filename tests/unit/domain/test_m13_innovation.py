"""Unit tests for M13 innovation differentiators."""

from __future__ import annotations

from datetime import UTC, datetime

from workloadpilot.domain import (
    API_GROUP_VERSION,
    WORKFLOW_KIND,
    BatchWorkflow,
    ClusterResourceBudget,
    SchedulingReasonCode,
    StagePhase,
    StageStatus,
    WorkflowDAG,
    WorkflowPhase,
    WorkflowStatus,
    evaluate_resource_admission,
    explain_workflow_scheduling,
)


def _wf(suspend: bool = False) -> BatchWorkflow:
    return BatchWorkflow.model_validate(
        {
            "apiVersion": API_GROUP_VERSION,
            "kind": WORKFLOW_KIND,
            "metadata": {"name": "m13-wf", "namespace": "default"},
            "spec": {
                "suspend": suspend,
                "maxParallelStages": 2,
                "stages": [
                    {
                        "name": "extract",
                        "image": "ghcr.io/example/extract:1.0.0",
                        "resources": {"requests": {"cpu": "500m", "memory": "256Mi"}},
                    },
                    {
                        "name": "approve",
                        "image": "ghcr.io/example/deploy:1.0.0",
                        "dependsOn": ["extract"],
                        "requiresApproval": True,
                    },
                    {
                        "name": "publish",
                        "image": "ghcr.io/example/publish:1.0.0",
                        "dependsOn": ["approve"],
                    },
                ],
            },
            "status": {
                "phase": WorkflowPhase.RUNNING.value,
                "stages": {
                    "extract": StageStatus(phase=StagePhase.SUCCEEDED, attempts=1).model_dump(),
                    "approve": StageStatus(phase=StagePhase.WAITING_APPROVAL).model_dump(),
                    "publish": StageStatus(phase=StagePhase.PENDING).model_dump(),
                },
            },
        }
    )


def test_explain_workflow_scheduling_covers_succeeded_approval_and_deps() -> None:
    wf = _wf()
    dag = WorkflowDAG.from_workflow(wf)
    decisions = {
        d.stage_name: d
        for d in explain_workflow_scheduling(
            wf, dag, now_utc=datetime(2026, 12, 19, 0, 0, 0, tzinfo=UTC)
        )
    }
    assert decisions["extract"].reason_code == SchedulingReasonCode.SUCCEEDED
    assert decisions["approve"].reason_code == SchedulingReasonCode.WAITING_APPROVAL
    assert decisions["publish"].reason_code == SchedulingReasonCode.WAITING_DEPENDENCIES
    assert decisions["publish"].blocking_dependencies == ("approve",)


def test_explain_workflow_scheduling_handles_suspended_and_queued() -> None:
    wf = _wf(suspend=True).model_copy(
        update={
            "status": WorkflowStatus(
                phase=WorkflowPhase.SUSPENDED,
                stages={"extract": StageStatus(phase=StagePhase.PENDING)},
            )
        }
    )
    dag = WorkflowDAG.from_workflow(wf)
    decisions = {d.stage_name: d for d in explain_workflow_scheduling(wf, dag)}
    assert decisions["extract"].reason_code == SchedulingReasonCode.WORKFLOW_SUSPENDED


def test_resource_aware_admission_admits_and_defers_with_explanations() -> None:
    wf = _wf()
    tight_budget = ClusterResourceBudget(
        max_cpu_millicores=500,
        max_memory_bytes=256 * 1024 * 1024,
        used_cpu_millicores=200,
        used_memory_bytes=0,
    )
    denied = evaluate_resource_admission(wf, tight_budget)
    assert denied.admitted is False
    assert denied.reason_code in {"INSUFFICIENT_CPU", "INSUFFICIENT_CPU_AND_MEMORY"}

    ample_budget = ClusterResourceBudget(
        max_cpu_millicores=2000,
        max_memory_bytes=2 * 1024 * 1024 * 1024,
        used_cpu_millicores=0,
        used_memory_bytes=0,
    )
    allowed = evaluate_resource_admission(wf, ample_budget)
    assert allowed.admitted is True
    assert allowed.reason_code == "RESOURCE_BUDGET_AVAILABLE"
