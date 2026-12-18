"""Idempotent, restart-safe reconciliation engine for BatchWorkflow resources."""

from __future__ import annotations

import random
from collections.abc import Mapping
from datetime import datetime
from threading import Lock
from typing import Any, Literal

from kubernetes import client
from pydantic import BaseModel, ConfigDict
from pydantic import ValidationError as PydanticValidationError

from workloadpilot.domain import (
    TERMINAL_WORKFLOW_PHASES,
    Clock,
    DomainValidationError,
    RandomSource,
    RetryDecision,
    StagePhase,
    StageStatus,
    ValidationResult,
    WorkflowDAG,
    WorkflowPhase,
    WorkflowStage,
    WorkflowStatus,
    apply_failure_policy_to_statuses,
    begin_stage_attempt,
    ensure_utc_datetime,
    evaluate_retrying_stage,
    evaluate_stage_failure,
    evaluate_workflow_deadline,
    format_job_name,
    transition_stage_phase,
    utc_now,
    validate_workflow,
)
from workloadpilot.kubernetes import (
    LABEL_STAGE,
    LABEL_WORKFLOW,
    JobBuilderConfig,
    JobObservation,
    KubernetesAdapterError,
    KubernetesClientPort,
    KubernetesConflictError,
    ObservedJobState,
    PodTerminationObservation,
    apply_job_observation_to_stage_status,
    build_stage_job,
    build_workflow_status,
    build_workflow_status_patch,
    initialize_workflow_status,
    observe_job,
    parse_batch_workflow,
    redact_job_for_logging,
    select_latest_pod_termination,
)
from workloadpilot.observability.logging import get_logger, log_context, sanitize_message
from workloadpilot.operator.settings import OperatorSettings

logger = get_logger("operator.reconciler")


class ReconcileEvent(BaseModel):
    """Kubernetes Event descriptor produced during workflow reconciliation."""

    model_config = ConfigDict(frozen=True)

    type: Literal["Normal", "Warning"]
    reason: str
    message: str


class ReconcileResult(BaseModel):
    """Structured outcome of a single BatchWorkflow reconciliation pass."""

    model_config = ConfigDict(frozen=True)

    workflow_name: str
    namespace: str
    workflow_status: WorkflowStatus
    created_jobs: tuple[str, ...] = ()
    deleted_jobs: tuple[str, ...] = ()
    adopted_jobs: tuple[str, ...] = ()
    events: tuple[ReconcileEvent, ...] = ()
    validation_result: ValidationResult | None = None
    status_patched: bool = False


def _index_jobs(
    jobs: list[client.V1Job],
) -> tuple[
    dict[str, tuple[client.V1Job, JobObservation]],
    dict[tuple[str, int], tuple[client.V1Job, JobObservation]],
]:
    by_name: dict[str, tuple[client.V1Job, JobObservation]] = {}
    by_stage_attempt: dict[tuple[str, int], tuple[client.V1Job, JobObservation]] = {}
    for job in jobs:
        obs = observe_job(job)
        if obs.job_name:
            by_name[obs.job_name] = (job, obs)
        if obs.stage_name is not None and obs.attempt is not None:
            by_stage_attempt[(obs.stage_name, obs.attempt)] = (job, obs)
    return by_name, by_stage_attempt


def _extract_identity(raw_workflow: Mapping[str, Any]) -> tuple[str, str, int | None]:
    metadata = raw_workflow.get("metadata")
    if isinstance(metadata, Mapping):
        name = str(metadata.get("name") or "unknown")
        namespace = str(metadata.get("namespace") or "default")
        raw_gen = metadata.get("generation")
        generation = raw_gen if isinstance(raw_gen, int) and raw_gen >= 0 else None
        return namespace, name, generation
    return "default", "unknown", None


def _adopt_existing_job(
    stage_status: StageStatus,
    job_obs: JobObservation,
    *,
    now_utc: datetime,
) -> StageStatus:
    """Adopt a discovered cluster Job into StageStatus without recreating it."""
    started = stage_status.started_at or job_obs.start_time or now_utc
    attempt_start = job_obs.start_time or now_utc
    adopted_attempt = (
        job_obs.attempt if job_obs.attempt is not None else max(1, stage_status.attempts)
    )
    return stage_status.model_copy(
        update={
            "phase": StagePhase.RUNNING,
            "attempts": max(stage_status.attempts, adopted_attempt),
            "current_job_name": job_obs.job_name,
            "started_at": started,
            "attempt_started_at": attempt_start,
            "attempt_finished_at": None,
            "next_retry_at": None,
            "finished_at": None,
            "reason": "JobAdopted",
            "message": f"Adopted existing Kubernetes Job '{job_obs.job_name}'",
        }
    )


class WorkflowReconciler:
    """Coordinates BatchWorkflow reconciliation using domain engines and KubernetesClientPort."""

    def __init__(
        self,
        k8s_client: KubernetesClientPort,
        *,
        operator_settings: OperatorSettings | None = None,
        job_builder_config: JobBuilderConfig | None = None,
        clock: Clock = utc_now,
        rng: RandomSource = random.random,
        max_conflict_retries: int = 2,
    ) -> None:
        self._client = k8s_client
        self._settings = operator_settings if operator_settings is not None else OperatorSettings()
        self._job_config = (
            job_builder_config
            if job_builder_config is not None
            else JobBuilderConfig(
                service_account_name=self._settings.job_service_account_name,
                read_only_root_filesystem=self._settings.job_read_only_root_filesystem,
            )
        )
        self._clock = clock
        self._rng = rng
        self._max_conflict_retries = max(0, max_conflict_retries)
        self._locks_guard = Lock()
        self._workflow_locks: dict[tuple[str, str], Lock] = {}

    def _lock_for(self, namespace: str, name: str) -> Lock:
        key = (namespace, name)
        with self._locks_guard:
            lock = self._workflow_locks.get(key)
            if lock is None:
                lock = Lock()
                self._workflow_locks[key] = lock
            return lock

    def _patch_status_if_changed(
        self,
        namespace: str,
        name: str,
        raw_workflow: Mapping[str, Any],
        next_status: WorkflowStatus,
    ) -> bool:
        patch_body = build_workflow_status_patch(next_status)
        if patch_body["status"] == raw_workflow.get("status"):
            return False
        self._client.patch_workflow_status(namespace, name, patch_body)
        return True

    def _observe_pod_safely(
        self, namespace: str, job_name: str
    ) -> PodTerminationObservation | None:
        try:
            pods = self._client.list_job_pods(namespace, job_name)
        except KubernetesAdapterError as exc:
            logger.warning(
                "Unable to inspect Job Pods; continuing with Job status only",
                extra={"job_name": job_name, "error": str(exc)},
            )
            return None
        return select_latest_pod_termination(pods)

    def _reconcile_once(
        self,
        raw_workflow: Mapping[str, Any],
        *,
        trigger: str,
    ) -> ReconcileResult:
        now_utc = ensure_utc_datetime(self._clock(), field_name="clock()")
        namespace, wf_name, generation = _extract_identity(raw_workflow)

        events: list[ReconcileEvent] = []
        created_jobs: list[str] = []
        deleted_jobs: list[str] = []
        adopted_jobs: list[str] = []

        # 1. Structural & domain parsing
        try:
            workflow = parse_batch_workflow(raw_workflow)
        except (PydanticValidationError, DomainValidationError) as exc:
            error_msg = sanitize_message(f"Invalid BatchWorkflow specification: {exc}")
            failed_status = WorkflowStatus(
                phase=WorkflowPhase.FAILED,
                observed_generation=generation,
                message=error_msg,
                finished_at=now_utc,
            )
            patched = self._patch_status_if_changed(namespace, wf_name, raw_workflow, failed_status)
            events.append(
                ReconcileEvent(type="Warning", reason="ValidationFailed", message=error_msg)
            )
            return ReconcileResult(
                workflow_name=wf_name,
                namespace=namespace,
                workflow_status=failed_status,
                events=tuple(events),
                status_patched=patched,
            )

        wf_name = workflow.metadata.name
        namespace = workflow.metadata.namespace
        wf_status = initialize_workflow_status(workflow)

        # If already terminal, remain idempotent and avoid recreating/mutating Jobs.
        if wf_status.phase in TERMINAL_WORKFLOW_PHASES:
            patched = self._patch_status_if_changed(namespace, wf_name, raw_workflow, wf_status)
            return ReconcileResult(
                workflow_name=wf_name,
                namespace=namespace,
                workflow_status=wf_status,
                events=tuple(events),
                status_patched=patched,
            )

        # 2. Comprehensive M03+M04 domain & DAG validation
        validation = validate_workflow(workflow)
        if not validation.valid:
            summary = "; ".join(
                f"[{issue.code}] {issue.field_path}: {issue.message}" for issue in validation.errors
            )
            sanitized_summary = sanitize_message(summary)
            failed_status = WorkflowStatus(
                phase=WorkflowPhase.FAILED,
                observed_generation=workflow.metadata.generation,
                message=sanitized_summary,
                started_at=wf_status.started_at,
                finished_at=now_utc,
                stages=wf_status.stages,
            )
            patched = self._patch_status_if_changed(namespace, wf_name, raw_workflow, failed_status)
            events.append(
                ReconcileEvent(
                    type="Warning",
                    reason="ValidationFailed",
                    message=sanitized_summary,
                )
            )
            return ReconcileResult(
                workflow_name=wf_name,
                namespace=namespace,
                workflow_status=failed_status,
                events=tuple(events),
                validation_result=validation,
                status_patched=patched,
            )

        dag = WorkflowDAG.from_workflow(workflow)
        stage_map: dict[str, WorkflowStage] = {s.name: s for s in workflow.spec.stages}
        stage_statuses: dict[str, StageStatus] = dict(wf_status.stages)

        # 3. Discover actual cluster Jobs for restart recovery & duplicate prevention
        cluster_jobs = self._client.list_workflow_jobs(namespace, wf_name)
        jobs_by_name, jobs_by_stage_attempt = _index_jobs(cluster_jobs)

        # 4. Reconcile active/retrying/orphaned stages against actual cluster Jobs
        for stage_name in dag.stage_order:
            stage = stage_map[stage_name]
            st = stage_statuses[stage_name]

            # Adopt orphaned Job (e.g. crash between create_job and patch_workflow_status)
            if st.phase in {StagePhase.PENDING, StagePhase.READY, StagePhase.RETRYING}:
                orphan = jobs_by_stage_attempt.get((stage_name, st.attempts + 1))
                if orphan is not None:
                    _, orphan_obs = orphan
                    st = _adopt_existing_job(st, orphan_obs, now_utc=now_utc)
                    stage_statuses[stage_name] = st
                    adopted_jobs.append(orphan_obs.job_name)
                    events.append(
                        ReconcileEvent(
                            type="Normal",
                            reason="JobAdopted",
                            message=f"Recovered stage '{stage_name}' Job '{orphan_obs.job_name}'",
                        )
                    )

            if st.phase == StagePhase.RUNNING:
                matched = (
                    jobs_by_name.get(st.current_job_name)
                    if st.current_job_name
                    else jobs_by_stage_attempt.get((stage_name, st.attempts))
                )
                if matched is None:
                    # Cluster Job disappeared externally before completion
                    eval_missing = evaluate_stage_failure(
                        stage,
                        workflow.spec,
                        st,
                        reason="JobMissing",
                        message=f"Kubernetes Job '{st.current_job_name}' not found in cluster",
                        workflow_status=wf_status,
                        now=now_utc,
                        rng=self._rng,
                    )
                    stage_statuses[stage_name] = eval_missing.updated_status
                    ev_reason = (
                        "StageRetryScheduled"
                        if eval_missing.decision == RetryDecision.RETRY_SCHEDULED
                        else "StageFailed"
                    )
                    events.append(
                        ReconcileEvent(
                            type="Warning",
                            reason=ev_reason,
                            message=(
                                f"Stage '{stage_name}' Job '{st.current_job_name}' missing: "
                                f"{eval_missing.reason}"
                            ),
                        )
                    )
                    continue

                _, job_obs = matched
                if job_obs.state in {ObservedJobState.SUCCEEDED, ObservedJobState.FAILED}:
                    pod_obs = (
                        self._observe_pod_safely(namespace, job_obs.job_name)
                        if job_obs.state == ObservedJobState.FAILED
                        else None
                    )
                    updated_st, eval_res = apply_job_observation_to_stage_status(
                        stage,
                        workflow,
                        st,
                        job_obs,
                        pod_observation=pod_obs,
                        workflow_status=wf_status,
                        now=now_utc,
                        rng=self._rng,
                    )
                    stage_statuses[stage_name] = updated_st
                    if updated_st.phase == StagePhase.SUCCEEDED:
                        events.append(
                            ReconcileEvent(
                                type="Normal",
                                reason="StageSucceeded",
                                message=(
                                    f"Stage '{stage_name}' attempt {updated_st.attempts} succeeded"
                                ),
                            )
                        )
                    elif (
                        eval_res is not None and eval_res.decision == RetryDecision.RETRY_SCHEDULED
                    ):
                        events.append(
                            ReconcileEvent(
                                type="Warning",
                                reason="StageRetryScheduled",
                                message=(
                                    f"Stage '{stage_name}' attempt {updated_st.attempts} failed; "
                                    f"retry scheduled at {updated_st.next_retry_at}"
                                ),
                            )
                        )
                    else:
                        events.append(
                            ReconcileEvent(
                                type="Warning",
                                reason="StageFailed",
                                message=(
                                    f"Stage '{stage_name}' failed terminally: {updated_st.reason}"
                                ),
                            )
                        )
                continue

            if st.phase == StagePhase.RETRYING:
                retrying_next = evaluate_retrying_stage(
                    stage,
                    workflow.spec,
                    st,
                    workflow_status=wf_status,
                    now=now_utc,
                )
                stage_statuses[stage_name] = retrying_next
                if retrying_next.phase == StagePhase.FAILED:
                    events.append(
                        ReconcileEvent(
                            type="Warning",
                            reason=retrying_next.reason or "DeadlineExceeded",
                            message=f"Stage '{stage_name}' failed during retry backoff",
                        )
                    )

        # 5. Suspend check (never schedule new Jobs while suspended; preserve running Jobs)
        if workflow.spec.suspend:
            next_status = build_workflow_status(
                workflow,
                dag,
                stage_statuses,
                current_status=wf_status,
                message="Workflow execution suspended",
                now=now_utc,
            )
            patched = self._patch_status_if_changed(namespace, wf_name, raw_workflow, next_status)
            if patched:
                events.append(
                    ReconcileEvent(
                        type="Normal",
                        reason="WorkflowSuspended",
                        message="Workflow suspended; new stage scheduling paused",
                    )
                )
            return ReconcileResult(
                workflow_name=wf_name,
                namespace=namespace,
                workflow_status=next_status,
                adopted_jobs=tuple(adopted_jobs),
                events=tuple(events),
                validation_result=validation,
                status_patched=patched,
            )

        # 6. Evaluate workflow deadline (separated detection, prevention, termination requests)
        deadline_outcome = evaluate_workflow_deadline(
            workflow.spec,
            dag,
            wf_status,
            stage_statuses,
            now=now_utc,
        )
        if deadline_outcome.deadline_exceeded:
            for stage_name in deadline_outcome.stages_to_skip:
                cur = stage_statuses[stage_name]
                transition_stage_phase(cur.phase, StagePhase.SKIPPED)
                stage_statuses[stage_name] = cur.model_copy(
                    update={
                        "phase": StagePhase.SKIPPED,
                        "reason": "WorkflowDeadlineExceeded",
                        "finished_at": now_utc,
                        "next_retry_at": None,
                    }
                )
            for stage_name in deadline_outcome.retrying_stages_to_fail:
                cur = stage_statuses[stage_name]
                transition_stage_phase(cur.phase, StagePhase.FAILED)
                stage_statuses[stage_name] = cur.model_copy(
                    update={
                        "phase": StagePhase.FAILED,
                        "reason": "WorkflowDeadlineExceeded",
                        "finished_at": now_utc,
                        "next_retry_at": None,
                    }
                )
            for req in deadline_outcome.termination_requests:
                if req.current_job_name and self._client.delete_job(
                    namespace, req.current_job_name
                ):
                    deleted_jobs.append(req.current_job_name)
            events.append(
                ReconcileEvent(
                    type="Warning",
                    reason="WorkflowDeadlineExceeded",
                    message="Workflow wall-clock deadline exceeded",
                )
            )

        # 7. Evaluate failure policy (FailFast / ContinueIndependent)
        stage_statuses, policy_outcome = apply_failure_policy_to_statuses(
            dag,
            workflow.spec.failure_policy,
            stage_statuses,
            now=now_utc,
        )
        for req in policy_outcome.termination_requests:
            if (
                req.current_job_name
                and req.current_job_name not in deleted_jobs
                and self._client.delete_job(namespace, req.current_job_name)
            ):
                deleted_jobs.append(req.current_job_name)

        # 8. Schedule ready DAG stages if scheduling is permitted
        if not deadline_outcome.stop_scheduling and not policy_outcome.stop_scheduling:
            completed = {
                name for name, st in stage_statuses.items() if st.phase == StagePhase.SUCCEEDED
            }
            pending = {
                name
                for name, st in stage_statuses.items()
                if st.phase in {StagePhase.PENDING, StagePhase.READY}
            }
            ready_names = dag.ready_stages(completed=completed, pending=pending)

            for stage_name in ready_names:
                cur = stage_statuses[stage_name]
                if cur.phase == StagePhase.PENDING:
                    transition_stage_phase(cur.phase, StagePhase.READY)
                    stage_statuses[stage_name] = cur.model_copy(update={"phase": StagePhase.READY})

            active_count = sum(
                1 for st in stage_statuses.values() if st.phase == StagePhase.RUNNING
            )
            max_parallel = min(
                workflow.spec.max_parallel_stages,
                self._settings.max_concurrent_stages_per_workflow,
            )
            available_slots = max(0, max_parallel - active_count)

            for stage_name in ready_names:
                if available_slots <= 0:
                    break
                stage = stage_map[stage_name]
                cur = stage_statuses[stage_name]
                next_attempt = cur.attempts + 1
                expected_job_name = format_job_name(wf_name, stage_name, attempt=next_attempt)

                existing_match = jobs_by_name.get(expected_job_name) or jobs_by_stage_attempt.get(
                    (stage_name, next_attempt)
                )
                if existing_match is not None:
                    _, existing_obs = existing_match
                    stage_statuses[stage_name] = _adopt_existing_job(
                        cur, existing_obs, now_utc=now_utc
                    )
                    adopted_jobs.append(existing_obs.job_name)
                    available_slots -= 1
                    continue

                started_status = begin_stage_attempt(
                    stage,
                    workflow.spec,
                    cur,
                    job_name=expected_job_name,
                    workflow_status=wf_status,
                    now=now_utc,
                )
                job = build_stage_job(
                    workflow,
                    stage,
                    attempt=next_attempt,
                    config=self._job_config,
                )
                try:
                    self._client.create_job(namespace, job)
                    created_jobs.append(expected_job_name)
                    stage_statuses[stage_name] = started_status
                    logger.info(
                        "Scheduled stage Job",
                        extra={"trigger": trigger, "job": redact_job_for_logging(job)},
                    )
                    events.append(
                        ReconcileEvent(
                            type="Normal",
                            reason="JobScheduled",
                            message=(
                                f"Scheduled Job '{expected_job_name}' for stage '{stage_name}' "
                                f"(attempt {next_attempt})"
                            ),
                        )
                    )
                    available_slots -= 1
                except KubernetesConflictError:
                    existing_job = self._client.get_job(namespace, expected_job_name)
                    if existing_job is not None:
                        obs = observe_job(existing_job)
                        stage_statuses[stage_name] = _adopt_existing_job(cur, obs, now_utc=now_utc)
                        adopted_jobs.append(obs.job_name)
                        available_slots -= 1
                    else:
                        raise

        # 9. Compute and persist final WorkflowStatus
        failure_msg = (
            deadline_outcome.logical_failure_reason or policy_outcome.workflow_failure_reason
        )
        next_status = build_workflow_status(
            workflow,
            dag,
            stage_statuses,
            current_status=wf_status,
            deadline_exceeded=deadline_outcome.deadline_exceeded,
            message=failure_msg if wf_status.phase not in TERMINAL_WORKFLOW_PHASES else None,
            now=now_utc,
        )
        if (
            next_status.phase == WorkflowPhase.SUCCEEDED
            and wf_status.phase != WorkflowPhase.SUCCEEDED
        ):
            next_status = next_status.model_copy(
                update={"message": "All workflow stages completed successfully"}
            )
            events.append(
                ReconcileEvent(
                    type="Normal",
                    reason="WorkflowSucceeded",
                    message=f"BatchWorkflow '{wf_name}' succeeded",
                )
            )
        elif next_status.phase == WorkflowPhase.FAILED and wf_status.phase != WorkflowPhase.FAILED:
            events.append(
                ReconcileEvent(
                    type="Warning",
                    reason=next_status.message or "WorkflowFailed",
                    message=f"BatchWorkflow '{wf_name}' failed: {next_status.message}",
                )
            )

        patched = self._patch_status_if_changed(namespace, wf_name, raw_workflow, next_status)
        return ReconcileResult(
            workflow_name=wf_name,
            namespace=namespace,
            workflow_status=next_status,
            created_jobs=tuple(created_jobs),
            deleted_jobs=tuple(deleted_jobs),
            adopted_jobs=tuple(adopted_jobs),
            events=tuple(events),
            validation_result=validation,
            status_patched=patched,
        )

    def reconcile(
        self,
        raw_workflow: Mapping[str, Any],
        *,
        trigger: str = "reconcile",
    ) -> ReconcileResult:
        """Reconcile a BatchWorkflow resource with per-workflow locking and conflict retry."""
        namespace, wf_name, _ = _extract_identity(raw_workflow)
        lock = self._lock_for(namespace, wf_name)

        with lock, log_context(workflow_name=wf_name, namespace=namespace, trigger=trigger):
            current_obj: Mapping[str, Any] = raw_workflow
            attempt = 0
            while True:
                try:
                    return self._reconcile_once(current_obj, trigger=trigger)
                except KubernetesConflictError:
                    if attempt >= self._max_conflict_retries:
                        raise
                    attempt += 1
                    refreshed = self._client.get_workflow(namespace, wf_name)
                    if refreshed is None:
                        raise
                    current_obj = refreshed

    def handle_delete(self, raw_workflow: Mapping[str, Any]) -> tuple[str, ...]:
        """Clean up any Kubernetes Jobs owned by a deleted BatchWorkflow."""
        namespace, wf_name, _ = _extract_identity(raw_workflow)
        lock = self._lock_for(namespace, wf_name)
        deleted: list[str] = []
        with lock, log_context(workflow_name=wf_name, namespace=namespace, trigger="delete"):
            for job in self._client.list_workflow_jobs(namespace, wf_name):
                if (
                    job.metadata
                    and job.metadata.name
                    and self._client.delete_job(namespace, job.metadata.name)
                ):
                    deleted.append(job.metadata.name)
            logger.info(
                "Cleaned up workflow Jobs on deletion",
                extra={"deleted_jobs": deleted},
            )
        return tuple(deleted)

    def handle_child_job_event(self, raw_job: Mapping[str, Any]) -> ReconcileResult | None:
        """React to a labeled Kubernetes Job event by reconciling its parent BatchWorkflow."""
        metadata = raw_job.get("metadata")
        if not isinstance(metadata, Mapping):
            return None
        labels = metadata.get("labels")
        if not isinstance(labels, Mapping):
            return None
        wf_name = labels.get(LABEL_WORKFLOW)
        namespace = metadata.get("namespace") or "default"
        if not isinstance(wf_name, str) or not wf_name:
            return None

        stage_name = labels.get(LABEL_STAGE)
        with log_context(
            workflow_name=wf_name,
            namespace=str(namespace),
            stage=str(stage_name) if stage_name else None,
            trigger="job-event",
        ):
            parent = self._client.get_workflow(str(namespace), wf_name)
            if parent is None:
                return None
            return self.reconcile(parent, trigger="job-event")


__all__ = [
    "ReconcileEvent",
    "ReconcileResult",
    "WorkflowReconciler",
]
