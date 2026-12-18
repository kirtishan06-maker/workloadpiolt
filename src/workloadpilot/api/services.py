"""Application service layer connecting FastAPI routes to Kubernetes and domain engines."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import ValidationError as PydanticValidationError

from workloadpilot.api.schemas import (
    AttemptHistoryResponse,
    AttemptRecord,
    DAGEdge,
    DAGNode,
    DAGTopologyResponse,
    FailureReplayTimelineResponse,
    LifecycleActionResponse,
    OverviewStatsResponse,
    ReadinessResponse,
    SchedulingExplanationItem,
    SchedulingExplanationResponse,
    StageDetailResponse,
    StageListResponse,
    TimelineEntry,
    WorkflowCreateRequest,
    WorkflowDetailResponse,
    WorkflowEventItem,
    WorkflowEventListResponse,
    WorkflowListResponse,
    WorkflowSummary,
)
from workloadpilot.domain import (
    API_GROUP,
    API_GROUP_VERSION,
    WORKFLOW_KIND,
    BatchWorkflow,
    DomainValidationError,
    StagePhase,
    StageStatus,
    WorkflowDAG,
    WorkflowPhase,
    WorkflowStatus,
    compute_attempt_duration,
    explain_workflow_scheduling,
    validate_dns_label,
    validate_dns_subdomain,
    validate_workflow,
)
from workloadpilot.kubernetes import (
    KubernetesAdapterError,
    KubernetesNotFoundError,
    SecurityPolicyError,
    WorkflowControlClientPort,
    WorkloadSecurityPolicy,
    audit_workflow_security,
    initialize_workflow_status,
    observe_job,
    parse_batch_workflow,
    select_latest_pod_termination,
)
from workloadpilot.observability.logging import sanitize_message
from workloadpilot.operator.recovery import verify_job_ownership


class ApiWorkflowValidationError(ValueError):
    """Raised when a workflow payload fails M03/M04 validation or M09 security audit."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "WORKFLOW_VALIDATION_FAILED",
    ) -> None:
        super().__init__(sanitize_message(message))
        self.code = code


def _parse_iso_datetime(raw: Any) -> datetime | None:
    if raw is None:
        return None

    if isinstance(raw, datetime):
        if raw.tzinfo is None:
            return raw.replace(tzinfo=UTC)
        return raw.astimezone(UTC)

    if isinstance(raw, str) and raw.strip():
        text = raw.strip()
        if text.endswith("Z"):
            text = f"{text[:-1]}+00:00"

        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None

        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)

    return None


def _is_queued(status: WorkflowStatus) -> bool:
    return status.phase == WorkflowPhase.PENDING and any(
        condition.type == "Queued" and condition.status == "True" for condition in status.conditions
    )


def _paginate[T](
    items: list[T],
    *,
    page: int,
    page_size: int,
) -> tuple[list[T], int, bool]:
    total = len(items)
    start = (page - 1) * page_size
    end = start + page_size
    return items[start:end], total, end < total


def _metadata_mapping(raw: Mapping[str, Any]) -> Mapping[str, Any]:
    """Return metadata as a mapping without allowing None or malformed values."""
    metadata = raw.get("metadata")
    if isinstance(metadata, Mapping):
        return metadata
    return {}


def _to_summary(
    workflow: BatchWorkflow,
    raw: Mapping[str, Any],
) -> WorkflowSummary:
    metadata_raw = _metadata_mapping(raw)
    status = initialize_workflow_status(workflow)

    return WorkflowSummary(
        name=workflow.metadata.name,
        namespace=workflow.metadata.namespace,
        uid=workflow.metadata.uid,
        generation=workflow.metadata.generation,
        observed_generation=status.observed_generation,
        phase=status.phase,
        suspend=workflow.spec.suspend,
        queued=_is_queued(status),
        stage_count=len(workflow.spec.stages),
        active_stages=status.active_stages,
        succeeded_stages=status.succeeded_stages,
        failed_stages=status.failed_stages,
        message=sanitize_message(status.message) if status.message else None,
        started_at=status.started_at,
        finished_at=status.finished_at,
        created_at=_parse_iso_datetime(metadata_raw.get("creationTimestamp")),
        labels=dict(workflow.metadata.labels),
    )


class WorkflowApiService:
    """Reads and mutates BatchWorkflow state directly via the Kubernetes adapter."""

    def __init__(
        self,
        k8s_client: WorkflowControlClientPort,
        *,
        security_policy: WorkloadSecurityPolicy | None = None,
    ) -> None:
        self._client = k8s_client
        self._security_policy = security_policy or WorkloadSecurityPolicy()

    def check_readiness(
        self,
        *,
        namespace: str | None = None,
    ) -> ReadinessResponse:
        now = datetime.now(UTC)

        try:
            self._client.list_workflows(namespace=namespace)
            return ReadinessResponse(
                ready=True,
                kubernetes_reachable=True,
                message="Kubernetes API reachable",
                timestamp=now,
            )
        except KubernetesAdapterError as exc:
            return ReadinessResponse(
                ready=False,
                kubernetes_reachable=False,
                message=sanitize_message(str(exc)),
                timestamp=now,
            )

    def _get_workflow_or_404(
        self,
        namespace: str,
        name: str,
    ) -> tuple[BatchWorkflow, dict[str, Any]]:
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="name")
        raw = self._client.get_workflow(ns, wf_name)

        if raw is None:
            raise KubernetesNotFoundError(f"BatchWorkflow '{ns}/{wf_name}' not found")

        workflow = parse_batch_workflow(raw)
        return workflow, raw

    def get_overview(
        self,
        *,
        namespace: str | None = None,
    ) -> OverviewStatsResponse:
        raw_items = self._client.list_workflows(namespace=namespace)
        by_phase: dict[str, int] = {phase.value: 0 for phase in WorkflowPhase}
        queued = 0
        active_stages = 0
        succeeded_stages = 0
        failed_stages = 0
        parsed_count = 0

        for raw in raw_items:
            try:
                workflow = parse_batch_workflow(raw)
            except (PydanticValidationError, DomainValidationError):
                continue

            parsed_count += 1
            status = initialize_workflow_status(workflow)
            by_phase[status.phase.value] = by_phase.get(status.phase.value, 0) + 1

            if _is_queued(status):
                queued += 1

            active_stages += status.active_stages
            succeeded_stages += status.succeeded_stages
            failed_stages += status.failed_stages

        return OverviewStatsResponse(
            namespace=namespace,
            total_workflows=parsed_count,
            pending_workflows=by_phase.get(WorkflowPhase.PENDING.value, 0),
            queued_workflows=queued,
            running_workflows=by_phase.get(WorkflowPhase.RUNNING.value, 0),
            succeeded_workflows=by_phase.get(WorkflowPhase.SUCCEEDED.value, 0),
            failed_workflows=by_phase.get(WorkflowPhase.FAILED.value, 0),
            suspended_workflows=by_phase.get(WorkflowPhase.SUSPENDED.value, 0),
            cancelled_workflows=by_phase.get(WorkflowPhase.CANCELLED.value, 0),
            active_stages=active_stages,
            succeeded_stages=succeeded_stages,
            failed_stages=failed_stages,
            by_phase=by_phase,
        )

    def list_workflows(
        self,
        *,
        namespace: str | None = None,
        phase: WorkflowPhase | None = None,
        search: str | None = None,
        page: int = 1,
        page_size: int = 20,
    ) -> WorkflowListResponse:
        raw_items = self._client.list_workflows(namespace=namespace)
        query = search.strip().lower() if search else None
        summaries: list[WorkflowSummary] = []

        for raw in raw_items:
            try:
                workflow = parse_batch_workflow(raw)
            except (PydanticValidationError, DomainValidationError):
                continue

            summary = _to_summary(workflow, raw)

            if phase is not None and summary.phase != phase:
                continue

            if (
                query
                and query not in summary.name.lower()
                and query not in summary.namespace.lower()
            ):
                continue

            summaries.append(summary)

        summaries.sort(
            key=lambda item: (
                item.created_at or datetime.min.replace(tzinfo=UTC),
                item.name,
            ),
            reverse=True,
        )

        paged, total, has_next = _paginate(
            summaries,
            page=page,
            page_size=page_size,
        )

        return WorkflowListResponse(
            items=paged,
            total=total,
            page=page,
            page_size=page_size,
            has_next=has_next,
        )

    def create_workflow(
        self,
        request: WorkflowCreateRequest,
    ) -> WorkflowDetailResponse:
        workflow = BatchWorkflow(
            api_version=API_GROUP_VERSION,
            kind=WORKFLOW_KIND,
            metadata=request.metadata,
            spec=request.spec,
        )

        validation = validate_workflow(workflow)
        if not validation.valid:
            message = "; ".join(
                f"[{issue.code}] {issue.field_path}: {issue.message}" for issue in validation.errors
            )
            raise ApiWorkflowValidationError(
                message,
                code="WORKFLOW_VALIDATION_FAILED",
            )

        audit = audit_workflow_security(
            workflow,
            policy=self._security_policy,
        )
        if not audit.allowed:
            raise SecurityPolicyError(audit)

        body = workflow.to_k8s_dict(include_status=False)
        created_raw = self._client.create_workflow(
            workflow.metadata.namespace,
            body,
        )
        created_workflow = parse_batch_workflow(created_raw)
        return self._to_detail(created_workflow, created_raw)

    def _to_detail(
        self,
        workflow: BatchWorkflow,
        raw: Mapping[str, Any],
    ) -> WorkflowDetailResponse:
        metadata_raw = _metadata_mapping(raw)
        status = initialize_workflow_status(workflow)
        levels: list[list[str]] = []

        try:
            dag = WorkflowDAG.from_workflow(workflow)
            levels = [list(level) for level in dag.execution_levels]
        except DomainValidationError:
            levels = []

        return WorkflowDetailResponse(
            api_version=workflow.api_version,
            kind=workflow.kind,
            metadata=workflow.metadata,
            spec=workflow.spec,
            status=status,
            conditions=list(status.conditions),
            execution_levels=levels,
            queued=_is_queued(status),
            created_at=_parse_iso_datetime(metadata_raw.get("creationTimestamp")),
        )

    def get_workflow(
        self,
        namespace: str,
        name: str,
    ) -> WorkflowDetailResponse:
        workflow, raw = self._get_workflow_or_404(namespace, name)
        return self._to_detail(workflow, raw)

    def delete_workflow(
        self,
        namespace: str,
        name: str,
    ) -> LifecycleActionResponse:
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="name")
        deleted = self._client.delete_workflow(ns, wf_name)

        if not deleted:
            raise KubernetesNotFoundError(f"BatchWorkflow '{ns}/{wf_name}' not found")

        return LifecycleActionResponse(
            workflow_name=wf_name,
            namespace=ns,
            action="delete",
            applied=True,
            message=f"Deleted BatchWorkflow '{ns}/{wf_name}'",
        )

    def set_suspend(
        self,
        namespace: str,
        name: str,
        *,
        suspend: bool,
    ) -> LifecycleActionResponse:
        workflow, _ = self._get_workflow_or_404(namespace, name)

        patched_raw = self._client.patch_workflow_spec(
            workflow.metadata.namespace,
            workflow.metadata.name,
            {"suspend": suspend},
        )
        updated_workflow = parse_batch_workflow(patched_raw)
        status = initialize_workflow_status(updated_workflow)

        action: Literal["suspend", "resume"] = "suspend" if suspend else "resume"
        verb = "Suspended" if suspend else "Resumed"

        return LifecycleActionResponse(
            workflow_name=updated_workflow.metadata.name,
            namespace=updated_workflow.metadata.namespace,
            action=action,
            applied=True,
            message=(
                f"{verb} BatchWorkflow "
                f"'{updated_workflow.metadata.namespace}/"
                f"{updated_workflow.metadata.name}'"
            ),
            phase=status.phase,
        )

    def get_dag(
        self,
        namespace: str,
        name: str,
    ) -> DAGTopologyResponse:
        workflow, _ = self._get_workflow_or_404(namespace, name)
        dag = WorkflowDAG.from_workflow(workflow)
        status = initialize_workflow_status(workflow)

        levels = [list(level) for level in dag.execution_levels]
        level_map: dict[str, int] = {}

        for index, level in enumerate(levels):
            for stage_name in level:
                level_map[stage_name] = index

        nodes: list[DAGNode] = []
        edges: list[DAGEdge] = []

        for stage_name in dag.stage_order:
            stage_status = status.stages.get(
                stage_name,
                StageStatus(phase=StagePhase.PENDING),
            )
            dependencies = list(dag.dependencies_of(stage_name))

            nodes.append(
                DAGNode(
                    id=stage_name,
                    stage_name=stage_name,
                    level=level_map.get(stage_name, 0),
                    depends_on=dependencies,
                    phase=stage_status.phase,
                    attempts=stage_status.attempts,
                    current_job_name=stage_status.current_job_name,
                )
            )

            for dependency in dependencies:
                edges.append(
                    DAGEdge(
                        id=f"{dependency}->{stage_name}",
                        source=dependency,
                        target=stage_name,
                    )
                )

        return DAGTopologyResponse(
            workflow_name=workflow.metadata.name,
            namespace=workflow.metadata.namespace,
            topological_order=list(dag.topological_order),
            execution_levels=levels,
            nodes=nodes,
            edges=edges,
        )

    def list_stages(
        self,
        namespace: str,
        name: str,
    ) -> StageListResponse:
        workflow, _ = self._get_workflow_or_404(namespace, name)
        dag = WorkflowDAG.from_workflow(workflow)
        status = initialize_workflow_status(workflow)
        items: list[StageDetailResponse] = []

        for stage in workflow.spec.stages:
            stage_status = status.stages.get(
                stage.name,
                StageStatus(phase=StagePhase.PENDING),
            )
            duration = compute_attempt_duration(stage_status)

            items.append(
                StageDetailResponse(
                    workflow_name=workflow.metadata.name,
                    namespace=workflow.metadata.namespace,
                    spec=stage,
                    status=stage_status,
                    dependencies=list(dag.dependencies_of(stage.name)),
                    dependents=list(dag.dependents_of(stage.name)),
                    attempt_duration_seconds=(duration.total_seconds() if duration else None),
                )
            )

        return StageListResponse(
            workflow_name=workflow.metadata.name,
            namespace=workflow.metadata.namespace,
            items=items,
        )

    def get_stage(
        self,
        namespace: str,
        name: str,
        stage_name: str,
    ) -> StageDetailResponse:
        listing = self.list_stages(namespace, name)

        for item in listing.items:
            if item.spec.name == stage_name:
                return item

        raise KubernetesNotFoundError(
            f"Stage '{stage_name}' not found in BatchWorkflow '{namespace}/{name}'"
        )

    def list_attempts(
        self,
        namespace: str,
        name: str,
        *,
        stage_name: str | None = None,
        page: int = 1,
        page_size: int = 20,
    ) -> AttemptHistoryResponse:
        workflow, _ = self._get_workflow_or_404(namespace, name)

        jobs = self._client.list_workflow_jobs(
            workflow.metadata.namespace,
            workflow.metadata.name,
            stage_name=stage_name,
        )

        records: list[AttemptRecord] = []

        for job in jobs:
            ownership = verify_job_ownership(job, workflow)
            if not ownership.valid:
                continue

            observation = observe_job(job)
            if observation.stage_name is None or observation.attempt is None:
                continue

            pod_observation = None

            if observation.state.value == "Failed":
                try:
                    pods = self._client.list_job_pods(
                        workflow.metadata.namespace,
                        observation.job_name,
                    )
                    pod_observation = select_latest_pod_termination(pods)
                except KubernetesAdapterError:
                    pod_observation = None

            duration_seconds: float | None = None
            if observation.start_time is not None and observation.completion_time is not None:
                duration_seconds = max(
                    0.0,
                    (observation.completion_time - observation.start_time).total_seconds(),
                )

            raw_message = (
                pod_observation.message if pod_observation and pod_observation.message else None
            ) or observation.message

            records.append(
                AttemptRecord(
                    stage_name=observation.stage_name,
                    attempt=observation.attempt,
                    job_name=observation.job_name,
                    state=observation.state.value,
                    active_count=observation.active_count,
                    succeeded_count=observation.succeeded_count,
                    failed_count=observation.failed_count,
                    start_time=observation.start_time,
                    completion_time=observation.completion_time,
                    duration_seconds=duration_seconds,
                    exit_code=(pod_observation.exit_code if pod_observation else None),
                    reason=(
                        pod_observation.reason
                        if pod_observation and pod_observation.reason
                        else None
                    )
                    or observation.reason,
                    message=(sanitize_message(raw_message) if raw_message else None),
                )
            )

        records.sort(key=lambda record: (record.stage_name, record.attempt))

        paged, total, has_next = _paginate(
            records,
            page=page,
            page_size=page_size,
        )

        return AttemptHistoryResponse(
            workflow_name=workflow.metadata.name,
            namespace=workflow.metadata.namespace,
            items=paged,
            total=total,
            page=page,
            page_size=page_size,
            has_next=has_next,
        )

    def list_events(
        self,
        namespace: str,
        name: str,
        *,
        page: int = 1,
        page_size: int = 50,
    ) -> WorkflowEventListResponse:
        workflow, _ = self._get_workflow_or_404(namespace, name)
        raw_events = self._client.list_workflow_events(
            workflow.metadata.namespace,
            workflow.metadata.name,
        )

        items: list[WorkflowEventItem] = [
            WorkflowEventItem(
                type=str(event.get("type") or "Normal"),
                reason=str(event.get("reason") or "Unknown"),
                message=sanitize_message(str(event.get("message") or "")),
                count=max(1, int(event.get("count") or 1)),
                timestamp=_parse_iso_datetime(event.get("timestamp")),
                source=(str(event["source"]) if event.get("source") else None),
            )
            for event in raw_events
        ]

        items.sort(
            key=lambda event: event.timestamp or datetime.min.replace(tzinfo=UTC),
            reverse=True,
        )

        paged, total, has_next = _paginate(
            items,
            page=page,
            page_size=page_size,
        )

        return WorkflowEventListResponse(
            workflow_name=workflow.metadata.name,
            namespace=workflow.metadata.namespace,
            items=paged,
            total=total,
            page=page,
            page_size=page_size,
            has_next=has_next,
        )

    def get_explanations(
        self,
        namespace: str,
        name: str,
    ) -> SchedulingExplanationResponse:
        """Return deterministic reason codes and explanations for every stage."""
        workflow, _ = self._get_workflow_or_404(namespace, name)
        dag = WorkflowDAG.from_workflow(workflow)

        decisions = explain_workflow_scheduling(
            workflow,
            dag,
            now_utc=datetime.now(UTC),
        )

        return SchedulingExplanationResponse(
            workflow_name=workflow.metadata.name,
            namespace=workflow.metadata.namespace,
            decisions=[
                SchedulingExplanationItem(
                    stage_name=decision.stage_name,
                    phase=decision.phase,
                    reason_code=decision.reason_code.value,
                    explanation=decision.explanation,
                    blocking_dependencies=list(decision.blocking_dependencies),
                    next_retry_at=decision.next_retry_at,
                    attempts=decision.attempts,
                )
                for decision in decisions
            ],
        )

    def get_timeline(
        self,
        namespace: str,
        name: str,
    ) -> FailureReplayTimelineResponse:
        """Reconstruct a chronological timeline from persisted Kubernetes state."""
        attempts_response = self.list_attempts(
            namespace,
            name,
            page=1,
            page_size=500,
        )
        events_response = self.list_events(
            namespace,
            name,
            page=1,
            page_size=500,
        )

        entries: list[TimelineEntry] = []

        for attempt in attempts_response.items:
            if attempt.start_time is not None:
                entries.append(
                    TimelineEntry(
                        timestamp=attempt.start_time,
                        kind="attempt_started",
                        stage_name=attempt.stage_name,
                        attempt=attempt.attempt,
                        job_name=attempt.job_name,
                        reason="AttemptStarted",
                        message=(
                            f"Stage '{attempt.stage_name}' attempt "
                            f"{attempt.attempt} started ({attempt.job_name})"
                        ),
                    )
                )

            if attempt.state == "Succeeded":
                entries.append(
                    TimelineEntry(
                        timestamp=attempt.completion_time or attempt.start_time,
                        kind="attempt_succeeded",
                        stage_name=attempt.stage_name,
                        attempt=attempt.attempt,
                        job_name=attempt.job_name,
                        reason=attempt.reason or "JobSucceeded",
                        message=(
                            attempt.message
                            or (f"Stage '{attempt.stage_name}' attempt {attempt.attempt} succeeded")
                        ),
                        exit_code=attempt.exit_code,
                    )
                )

            elif attempt.state == "Failed":
                entries.append(
                    TimelineEntry(
                        timestamp=attempt.completion_time or attempt.start_time,
                        kind="attempt_failed",
                        stage_name=attempt.stage_name,
                        attempt=attempt.attempt,
                        job_name=attempt.job_name,
                        reason=attempt.reason or "JobFailed",
                        message=(
                            attempt.message
                            or (f"Stage '{attempt.stage_name}' attempt {attempt.attempt} failed")
                        ),
                        exit_code=attempt.exit_code,
                    )
                )

        for event in events_response.items:
            entries.append(
                TimelineEntry(
                    timestamp=event.timestamp,
                    kind="event",
                    reason=event.reason,
                    message=event.message,
                )
            )

        entries.sort(key=lambda entry: entry.timestamp or datetime.min.replace(tzinfo=UTC))

        return FailureReplayTimelineResponse(
            workflow_name=attempts_response.workflow_name,
            namespace=attempts_response.namespace,
            entries=entries,
        )

    def decide_stage_approval(
        self,
        namespace: str,
        name: str,
        stage_name: str,
        *,
        approve: bool,
    ) -> LifecycleActionResponse:
        """Approve or reject a stage waiting at a human approval gate."""
        workflow, _ = self._get_workflow_or_404(namespace, name)

        stage_names = {stage.name for stage in workflow.spec.stages}
        if stage_name not in stage_names:
            raise KubernetesNotFoundError(
                f"Stage '{stage_name}' not found in BatchWorkflow '{namespace}/{name}'"
            )

        target_key = f"{API_GROUP}/approved-stages" if approve else f"{API_GROUP}/rejected-stages"
        opposite_key = f"{API_GROUP}/rejected-stages" if approve else f"{API_GROUP}/approved-stages"

        annotations = workflow.metadata.annotations or {}

        existing_target = {
            item.strip() for item in annotations.get(target_key, "").split(",") if item.strip()
        }
        existing_opposite = {
            item.strip() for item in annotations.get(opposite_key, "").split(",") if item.strip()
        }

        existing_target.add(stage_name)
        existing_opposite.discard(stage_name)

        patched_raw = self._client.patch_workflow_annotations(
            workflow.metadata.namespace,
            workflow.metadata.name,
            {
                target_key: ",".join(sorted(existing_target)),
                opposite_key: ",".join(sorted(existing_opposite)),
            },
        )

        updated_workflow = parse_batch_workflow(patched_raw)
        status = initialize_workflow_status(updated_workflow)

        verb = "Approved" if approve else "Rejected"
        action: Literal["approve", "reject"] = "approve" if approve else "reject"

        return LifecycleActionResponse(
            workflow_name=updated_workflow.metadata.name,
            namespace=updated_workflow.metadata.namespace,
            action=action,
            applied=True,
            message=(
                f"{verb} stage '{stage_name}' in "
                f"'{updated_workflow.metadata.namespace}/"
                f"{updated_workflow.metadata.name}'"
            ),
            phase=status.phase,
        )


__all__ = ["ApiWorkflowValidationError", "WorkflowApiService"]
