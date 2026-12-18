"""Unit tests for M08 Job ownership verification, duplicate detection, and stale-state repair."""

from __future__ import annotations

from datetime import UTC, datetime

from kubernetes import client

from workloadpilot.domain import (
    API_GROUP_VERSION,
    WORKFLOW_KIND,
    BatchWorkflow,
    StagePhase,
    StageStatus,
    WorkflowPhase,
    WorkflowStatus,
)
from workloadpilot.kubernetes import (
    ANNOTATION_WORKFLOW_UID,
    LABEL_ATTEMPT,
    LABEL_MANAGED_BY,
    LABEL_STAGE,
    LABEL_WORKFLOW,
)
from workloadpilot.operator.recovery import (
    discover_workflow_jobs,
    repair_stale_stage_status,
    repair_workflow_started_at,
    verify_job_ownership,
)


def _sample_workflow(uid: str = "wf-uid-1") -> BatchWorkflow:
    return BatchWorkflow.model_validate(
        {
            "apiVersion": API_GROUP_VERSION,
            "kind": WORKFLOW_KIND,
            "metadata": {
                "name": "etl",
                "namespace": "team-a",
                "uid": uid,
                "generation": 1,
            },
            "spec": {
                "stages": [
                    {"name": "extract", "image": "python:3.12-slim"},
                    {"name": "load", "image": "python:3.12-slim", "dependsOn": ["extract"]},
                ]
            },
        }
    )


def _make_job(
    name: str = "etl-extract-a1",
    *,
    namespace: str = "team-a",
    managed_by: str = "workloadpilot",
    workflow_name: str = "etl",
    stage_name: str = "extract",
    attempt: str = "1",
    workflow_uid: str | None = "wf-uid-1",
    owner_refs: list[client.V1OwnerReference] | None = None,
    succeeded: int = 0,
    active: int = 0,
    failed: int = 0,
    start_time: datetime | None = None,
) -> client.V1Job:
    annotations = {ANNOTATION_WORKFLOW_UID: workflow_uid} if workflow_uid is not None else {}
    return client.V1Job(
        metadata=client.V1ObjectMeta(
            name=name,
            namespace=namespace,
            labels={
                LABEL_MANAGED_BY: managed_by,
                LABEL_WORKFLOW: workflow_name,
                LABEL_STAGE: stage_name,
                LABEL_ATTEMPT: attempt,
            },
            annotations=annotations,
            owner_references=owner_refs,
        ),
        status=client.V1JobStatus(
            succeeded=succeeded,
            active=active,
            failed=failed,
            start_time=start_time,
        ),
    )


def test_verify_job_ownership_accepts_valid_and_rejects_mismatches() -> None:
    wf = _sample_workflow()
    valid_owner = client.V1OwnerReference(
        api_version=API_GROUP_VERSION,
        kind=WORKFLOW_KIND,
        name="etl",
        uid="wf-uid-1",
    )
    assert verify_job_ownership(_make_job(owner_refs=[valid_owner]), wf).valid is True
    assert verify_job_ownership(_make_job(namespace="other-ns"), wf).reason == "NamespaceMismatch"
    assert (
        verify_job_ownership(_make_job(managed_by="someone-else"), wf).reason
        == "MissingOrInvalidManagedByLabel"
    )
    assert (
        verify_job_ownership(_make_job(workflow_name="other-wf"), wf).reason
        == "WorkflowLabelMismatch"
    )
    assert (
        verify_job_ownership(_make_job(stage_name="unknown-stage"), wf).reason
        == "UnknownStageLabel"
    )
    assert verify_job_ownership(_make_job(attempt="0"), wf).reason == "InvalidAttemptLabel"
    assert (
        verify_job_ownership(_make_job(workflow_uid="old-uid"), wf).reason
        == "WorkflowUIDAnnotationMismatch"
    )
    wrong_owner = client.V1OwnerReference(
        api_version=API_GROUP_VERSION,
        kind=WORKFLOW_KIND,
        name="etl",
        uid="different-uid",
    )
    assert (
        verify_job_ownership(_make_job(owner_refs=[wrong_owner]), wf).reason
        == "OwnerReferenceMismatch"
    )


def test_discover_workflow_jobs_resolves_duplicates_deterministically() -> None:
    wf = _sample_workflow()
    t1 = datetime(2026, 12, 18, 9, 0, 0, tzinfo=UTC)
    failed_job = _make_job(name="etl-extract-a1-old", failed=1, start_time=t1)
    succeeded_job = _make_job(name="etl-extract-a1-good", succeeded=1, start_time=t1)
    foreign_job = _make_job(name="foreign-job", workflow_uid="different-uid")

    report = discover_workflow_jobs([failed_job, succeeded_job, foreign_job], wf)
    assert len(report.rejected) == 1
    assert report.rejected[0].job_name == "foreign-job"
    assert report.valid_by_stage_attempt[("extract", 1)][1].job_name == "etl-extract-a1-good"
    assert report.duplicate_job_names == ("etl-extract-a1-old",)


def test_repair_stale_stage_and_workflow_status_without_losing_history() -> None:
    wf = _sample_workflow()
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
    earlier = datetime(2026, 12, 18, 11, 50, 0, tzinfo=UTC)

    verified_job = _make_job(name="etl-extract-a1", attempt="1", succeeded=1, start_time=earlier)
    discovery = discover_workflow_jobs([verified_job], wf)

    # 1. Running with attempts=0 and stale job reference -> repaired safely
    st_running = StageStatus(
        phase=StagePhase.RUNNING,
        attempts=0,
        current_job_name="missing-name",
        started_at=earlier,
    )
    repaired_run, run_repairs = repair_stale_stage_status(
        "extract", st_running, discovery, now_utc=now
    )
    assert repaired_run.attempts == 1
    assert repaired_run.current_job_name == "etl-extract-a1"
    assert {r.reason for r in run_repairs} == {
        "RepairedMissingAttemptCount",
        "RelinkedStaleJobReference",
    }

    # 2. Retrying with missing nextRetryAt -> set to now
    st_retrying = StageStatus(phase=StagePhase.RETRYING, attempts=1, next_retry_at=None)
    repaired_retry, retry_repairs = repair_stale_stage_status(
        "extract", st_retrying, discovery, now_utc=now
    )
    assert repaired_retry.next_retry_at == now
    assert retry_repairs[0].reason == "RepairedMissingNextRetryAt"

    # 3. Succeeded with attempts=0 and NO matching succeeded Job -> reset to Pending (never fake)
    empty_discovery = discover_workflow_jobs([], wf)
    st_fake_ok = StageStatus(phase=StagePhase.SUCCEEDED, attempts=0)
    repaired_fake, fake_repairs = repair_stale_stage_status(
        "load", st_fake_ok, empty_discovery, now_utc=now
    )
    assert repaired_fake.phase == StagePhase.PENDING
    assert fake_repairs[0].reason == "ResetInvalidSucceededStage"

    # 4. Workflow missing started_at while a stage started earlier -> restored from stage history
    wf_status = WorkflowStatus(phase=WorkflowPhase.RUNNING, started_at=None)
    repaired_wf, wf_repair = repair_workflow_started_at(
        wf_status, {"extract": StageStatus(phase=StagePhase.RUNNING, started_at=earlier)}
    )
    assert repaired_wf.started_at == earlier
    assert wf_repair is not None and wf_repair.reason == "RestoredWorkflowStartedAt"
