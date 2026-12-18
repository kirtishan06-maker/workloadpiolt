"""Job ownership verification, duplicate detection, and stale-state recovery helpers."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from kubernetes import client
from pydantic import BaseModel, ConfigDict

from workloadpilot.domain import (
    API_GROUP_VERSION,
    WORKFLOW_KIND,
    BatchWorkflow,
    StagePhase,
    StageStatus,
    WorkflowStatus,
)
from workloadpilot.kubernetes import (
    ANNOTATION_WORKFLOW_UID,
    LABEL_ATTEMPT,
    LABEL_MANAGED_BY,
    LABEL_STAGE,
    LABEL_WORKFLOW,
    JobObservation,
    ObservedJobState,
    observe_job,
)


class JobOwnershipResult(BaseModel):
    """Result of verifying whether a discovered Kubernetes Job belongs to a BatchWorkflow."""

    model_config = ConfigDict(frozen=True)

    valid: bool
    reason: str
    job_name: str
    stage_name: str | None = None
    attempt: int | None = None


class JobDiscoveryReport(BaseModel):
    """Indexed, ownership-verified view of Jobs discovered for a BatchWorkflow."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    valid_by_name: dict[str, tuple[client.V1Job, JobObservation]]
    valid_by_stage_attempt: dict[tuple[str, int], tuple[client.V1Job, JobObservation]]
    rejected: tuple[JobOwnershipResult, ...] = ()
    duplicate_job_names: tuple[str, ...] = ()


class StaleStateRepair(BaseModel):
    """Record of a conservative stale-state repair performed during reconciliation."""

    model_config = ConfigDict(frozen=True)

    scope: str
    reason: str
    message: str


def _parse_positive_int(raw: str | None) -> int | None:
    if raw is None:
        return None
    try:
        parsed = int(raw)
    except ValueError:
        return None
    return parsed if parsed >= 1 else None


def verify_job_ownership(job: client.V1Job, workflow: BatchWorkflow) -> JobOwnershipResult:
    """Verify namespace, labels, annotations, and owner references for a candidate Job."""
    metadata = job.metadata
    job_name = metadata.name if metadata and metadata.name else ""
    if not metadata or not job_name:
        return JobOwnershipResult(valid=False, reason="MissingMetadata", job_name=job_name)

    if metadata.namespace and metadata.namespace != workflow.metadata.namespace:
        return JobOwnershipResult(
            valid=False,
            reason="NamespaceMismatch",
            job_name=job_name,
        )

    labels = dict(metadata.labels or {})
    if labels.get(LABEL_MANAGED_BY) != "workloadpilot":
        return JobOwnershipResult(
            valid=False,
            reason="MissingOrInvalidManagedByLabel",
            job_name=job_name,
        )
    if labels.get(LABEL_WORKFLOW) != workflow.metadata.name:
        return JobOwnershipResult(
            valid=False,
            reason="WorkflowLabelMismatch",
            job_name=job_name,
        )

    stage_name = labels.get(LABEL_STAGE)
    valid_stage_names = {stage.name for stage in workflow.spec.stages}
    if not stage_name or stage_name not in valid_stage_names:
        return JobOwnershipResult(
            valid=False,
            reason="UnknownStageLabel",
            job_name=job_name,
            stage_name=stage_name,
        )

    attempt = _parse_positive_int(labels.get(LABEL_ATTEMPT))
    if attempt is None:
        return JobOwnershipResult(
            valid=False,
            reason="InvalidAttemptLabel",
            job_name=job_name,
            stage_name=stage_name,
        )

    annotations = dict(metadata.annotations or {})
    annotated_uid = annotations.get(ANNOTATION_WORKFLOW_UID)
    if workflow.metadata.uid and annotated_uid and annotated_uid != workflow.metadata.uid:
        return JobOwnershipResult(
            valid=False,
            reason="WorkflowUIDAnnotationMismatch",
            job_name=job_name,
            stage_name=stage_name,
            attempt=attempt,
        )

    owner_refs = list(metadata.owner_references or [])
    if owner_refs:
        matching_owner = any(
            ref.api_version == API_GROUP_VERSION
            and ref.kind == WORKFLOW_KIND
            and ref.name == workflow.metadata.name
            and (not workflow.metadata.uid or not ref.uid or ref.uid == workflow.metadata.uid)
            for ref in owner_refs
        )
        if not matching_owner:
            return JobOwnershipResult(
                valid=False,
                reason="OwnerReferenceMismatch",
                job_name=job_name,
                stage_name=stage_name,
                attempt=attempt,
            )

    return JobOwnershipResult(
        valid=True,
        reason="Verified",
        job_name=job_name,
        stage_name=stage_name,
        attempt=attempt,
    )


def _job_rank(obs: JobObservation) -> tuple[int, float]:
    """Deterministic preference rank when multiple Jobs exist for the same (stage, attempt)."""
    state_priority = {
        ObservedJobState.SUCCEEDED: 4,
        ObservedJobState.ACTIVE: 3,
        ObservedJobState.FAILED: 2,
        ObservedJobState.UNKNOWN: 1,
    }
    ts = obs.start_time.timestamp() if obs.start_time is not None else 0.0
    return (state_priority.get(obs.state, 0), ts)


def discover_workflow_jobs(
    jobs: Sequence[client.V1Job],
    workflow: BatchWorkflow,
) -> JobDiscoveryReport:
    """Validate ownership of discovered Jobs and deterministically resolve duplicate attempts."""
    valid_by_name: dict[str, tuple[client.V1Job, JobObservation]] = {}
    valid_by_stage_attempt: dict[tuple[str, int], tuple[client.V1Job, JobObservation]] = {}
    rejected: list[JobOwnershipResult] = []
    duplicates: list[str] = []

    for job in jobs:
        ownership = verify_job_ownership(job, workflow)
        if not ownership.valid:
            rejected.append(ownership)
            continue

        obs = observe_job(job)
        if obs.job_name:
            valid_by_name[obs.job_name] = (job, obs)

        if ownership.stage_name is not None and ownership.attempt is not None:
            key = (ownership.stage_name, ownership.attempt)
            existing = valid_by_stage_attempt.get(key)
            if existing is None:
                valid_by_stage_attempt[key] = (job, obs)
            else:
                _, existing_obs = existing
                if _job_rank(obs) > _job_rank(existing_obs):
                    duplicates.append(existing_obs.job_name)
                    valid_by_stage_attempt[key] = (job, obs)
                else:
                    duplicates.append(obs.job_name)

    return JobDiscoveryReport(
        valid_by_name=valid_by_name,
        valid_by_stage_attempt=valid_by_stage_attempt,
        rejected=tuple(rejected),
        duplicate_job_names=tuple(duplicates),
    )


def repair_stale_stage_status(
    stage_name: str,
    stage_status: StageStatus,
    discovery: JobDiscoveryReport,
    *,
    now_utc: datetime,
) -> tuple[StageStatus, tuple[StaleStateRepair, ...]]:
    """Conservatively repair inconsistent StageStatus without losing history or faking success."""
    repairs: list[StaleStateRepair] = []
    current = stage_status

    if current.phase == StagePhase.RUNNING:
        if current.attempts < 1:
            matched = (
                discovery.valid_by_name.get(current.current_job_name)
                if current.current_job_name
                else None
            )
            inferred_attempt = (
                matched[1].attempt if matched and matched[1].attempt is not None else 1
            )
            current = current.model_copy(update={"attempts": inferred_attempt})
            repairs.append(
                StaleStateRepair(
                    scope=f"stage:{stage_name}",
                    reason="RepairedMissingAttemptCount",
                    message=(
                        f"Running stage '{stage_name}' had attempts=0; "
                        f"restored attempts={inferred_attempt}"
                    ),
                )
            )

        if current.current_job_name and current.current_job_name not in discovery.valid_by_name:
            fallback = discovery.valid_by_stage_attempt.get((stage_name, current.attempts))
            if fallback is not None:
                _, fb_obs = fallback
                current = current.model_copy(
                    update={
                        "current_job_name": fb_obs.job_name,
                        "reason": "RelinkedJob",
                        "message": (
                            f"Relinked stage '{stage_name}' from missing Job "
                            f"to verified Job '{fb_obs.job_name}'"
                        ),
                    }
                )
                repairs.append(
                    StaleStateRepair(
                        scope=f"stage:{stage_name}",
                        reason="RelinkedStaleJobReference",
                        message=(
                            f"Stage '{stage_name}' relinked to verified Job '{fb_obs.job_name}'"
                        ),
                    )
                )

    elif current.phase == StagePhase.RETRYING and current.next_retry_at is None:
        current = current.model_copy(
            update={
                "next_retry_at": now_utc,
                "reason": current.reason or "RecoveredMissingRetryDeadline",
            }
        )
        repairs.append(
            StaleStateRepair(
                scope=f"stage:{stage_name}",
                reason="RepairedMissingNextRetryAt",
                message=(
                    f"Retrying stage '{stage_name}' lacked nextRetryAt; "
                    f"set to current UTC time for safe recovery"
                ),
            )
        )

    elif current.phase == StagePhase.SUCCEEDED and current.attempts < 1:
        # Never fake a successful attempt count; preserve Succeeded only when a verified Job exists.
        verified_succeeded = [
            obs
            for (st_name, _), (_, obs) in discovery.valid_by_stage_attempt.items()
            if st_name == stage_name and obs.state == ObservedJobState.SUCCEEDED
        ]
        if verified_succeeded:
            best = max(verified_succeeded, key=_job_rank)
            current = current.model_copy(
                update={
                    "attempts": best.attempt or 1,
                    "current_job_name": best.job_name,
                    "finished_at": current.finished_at or best.completion_time or now_utc,
                }
            )
            repairs.append(
                StaleStateRepair(
                    scope=f"stage:{stage_name}",
                    reason="RestoredSucceededAttemptFromJob",
                    message=(
                        f"Restored succeeded attempt metadata for stage '{stage_name}' "
                        f"from verified Job '{best.job_name}'"
                    ),
                )
            )
        else:
            current = current.model_copy(
                update={
                    "phase": StagePhase.PENDING,
                    "finished_at": None,
                    "reason": "ClearedInconsistentSucceededStatus",
                    "message": (
                        f"Stage '{stage_name}' was marked Succeeded with attempts=0 "
                        f"and no verified succeeded Job; reset to Pending for safe replay"
                    ),
                }
            )
            repairs.append(
                StaleStateRepair(
                    scope=f"stage:{stage_name}",
                    reason="ResetInvalidSucceededStage",
                    message=(
                        f"Reset inconsistent Succeeded stage '{stage_name}' "
                        f"(attempts=0, no matching Job) to Pending"
                    ),
                )
            )

    return current, tuple(repairs)


def repair_workflow_started_at(
    workflow_status: WorkflowStatus,
    stage_statuses: dict[str, StageStatus],
) -> tuple[WorkflowStatus, StaleStateRepair | None]:
    """Restore missing workflow started_at from earliest stage timestamp without losing history."""
    if workflow_status.started_at is not None:
        return workflow_status, None
    stage_starts = [st.started_at for st in stage_statuses.values() if st.started_at is not None]
    if not stage_starts:
        return workflow_status, None
    earliest = min(stage_starts)
    repaired = workflow_status.model_copy(update={"started_at": earliest})
    return repaired, StaleStateRepair(
        scope="workflow",
        reason="RestoredWorkflowStartedAt",
        message=f"Restored workflow startedAt from earliest stage start ({earliest.isoformat()})",
    )


__all__ = [
    "JobDiscoveryReport",
    "JobOwnershipResult",
    "StaleStateRepair",
    "discover_workflow_jobs",
    "repair_stale_stage_status",
    "repair_workflow_started_at",
    "verify_job_ownership",
]
