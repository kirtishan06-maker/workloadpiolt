"""REST API router for WorkloadPilot BatchWorkflow orchestration."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Query, Response, status
from prometheus_client import CONTENT_TYPE_LATEST

from workloadpilot.api.authz import (
    Permission,
    Principal,
    ensure_namespace_access,
    require_permission,
)
from workloadpilot.api.schemas import (
    AttemptHistoryResponse,
    DAGTopologyResponse,
    ErrorResponse,
    FailureReplayTimelineResponse,
    HealthResponse,
    LifecycleActionResponse,
    OverviewStatsResponse,
    ReadinessResponse,
    SchedulingExplanationResponse,
    StageDetailResponse,
    StageListResponse,
    WorkflowCreateRequest,
    WorkflowDetailResponse,
    WorkflowEventListResponse,
    WorkflowListResponse,
)
from workloadpilot.api.services import WorkflowApiService
from workloadpilot.config import ApiSettings
from workloadpilot.domain import WorkflowPhase
from workloadpilot.observability.metrics import OperatorMetrics

_COMMON_ERRORS: dict[int | str, dict[str, object]] = {
    401: {
        "model": ErrorResponse,
        "description": "Authentication required or invalid token",
    },
    403: {
        "model": ErrorResponse,
        "description": "Insufficient permissions or namespace denied",
    },
    404: {"model": ErrorResponse, "description": "Resource not found"},
    409: {"model": ErrorResponse, "description": "Resource conflict"},
    422: {
        "model": ErrorResponse,
        "description": "Validation or security policy failure",
    },
    503: {
        "model": ErrorResponse,
        "description": "Kubernetes API unavailable",
    },
}


def build_api_router(
    *,
    service: WorkflowApiService,
    auth_dependency: Callable[..., Principal],
    api_settings: ApiSettings,
    metrics: OperatorMetrics,
) -> APIRouter:
    """Create the configured FastAPI APIRouter with injected dependencies."""
    router = APIRouter()

    read_wf = require_permission(Permission.WORKFLOWS_READ, auth_dependency)
    write_wf = require_permission(Permission.WORKFLOWS_WRITE, auth_dependency)
    control_wf = require_permission(Permission.WORKFLOWS_CONTROL, auth_dependency)
    delete_wf = require_permission(Permission.WORKFLOWS_DELETE, auth_dependency)
    read_overview = require_permission(Permission.OVERVIEW_READ, auth_dependency)
    read_metrics = require_permission(Permission.METRICS_READ, auth_dependency)

    @router.get("/healthz", response_model=HealthResponse, tags=["Health"])
    def healthz() -> HealthResponse:
        """Liveness probe endpoint."""
        return HealthResponse(timestamp=datetime.now(UTC))

    @router.get("/readyz", response_model=ReadinessResponse, tags=["Health"])
    def readyz(response: Response) -> ReadinessResponse:
        """Readiness probe verifying live Kubernetes API reachability."""
        readiness = service.check_readiness()
        if not readiness.ready:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return readiness

    @router.get("/metrics", tags=["Observability"], include_in_schema=True)
    def prometheus_metrics(
        _principal: Principal = Depends(read_metrics),  # noqa: B008
    ) -> Response:
        """Expose Prometheus text exposition metrics."""
        return Response(
            content=metrics.render_prometheus(),
            media_type=CONTENT_TYPE_LATEST,
        )

    @router.get(
        "/api/v1/overview",
        response_model=OverviewStatsResponse,
        responses=_COMMON_ERRORS,
        tags=["Overview"],
    )
    def get_overview(
        namespace: str | None = Query(default=None, min_length=1, max_length=63),
        principal: Principal = Depends(read_overview),  # noqa: B008
    ) -> OverviewStatsResponse:
        """Return aggregated workflow and stage counts from actual Kubernetes state."""
        ensure_namespace_access(principal, namespace)
        return service.get_overview(namespace=namespace)

    @router.get(
        "/api/v1/workflows",
        response_model=WorkflowListResponse,
        responses=_COMMON_ERRORS,
        tags=["Workflows"],
    )
    def list_workflows(
        namespace: str | None = Query(default=None, min_length=1, max_length=63),
        phase: WorkflowPhase | None = None,
        search: str | None = Query(default=None, max_length=128),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(
            default=api_settings.page_size_default,
            ge=1,
            le=api_settings.page_size_max,
        ),
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> WorkflowListResponse:
        """List BatchWorkflow resources with pagination and optional filters."""
        ensure_namespace_access(principal, namespace)
        return service.list_workflows(
            namespace=namespace,
            phase=phase,
            search=search,
            page=page,
            page_size=page_size,
        )

    @router.post(
        "/api/v1/workflows",
        response_model=WorkflowDetailResponse,
        status_code=status.HTTP_201_CREATED,
        responses=_COMMON_ERRORS,
        tags=["Workflows"],
    )
    def create_workflow(
        payload: WorkflowCreateRequest,
        principal: Principal = Depends(write_wf),  # noqa: B008
    ) -> WorkflowDetailResponse:
        """Validate, security-audit, and create a new BatchWorkflow custom resource."""
        ensure_namespace_access(principal, payload.metadata.namespace)
        return service.create_workflow(payload)

    @router.get(
        "/api/v1/workflows/{namespace}/{name}",
        response_model=WorkflowDetailResponse,
        responses=_COMMON_ERRORS,
        tags=["Workflows"],
    )
    def get_workflow(
        namespace: str,
        name: str,
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> WorkflowDetailResponse:
        """Fetch full BatchWorkflow metadata, spec, status, conditions, and DAG levels."""
        ensure_namespace_access(principal, namespace)
        return service.get_workflow(namespace, name)

    @router.delete(
        "/api/v1/workflows/{namespace}/{name}",
        response_model=LifecycleActionResponse,
        responses=_COMMON_ERRORS,
        tags=["Lifecycle"],
    )
    def delete_workflow(
        namespace: str,
        name: str,
        principal: Principal = Depends(delete_wf),  # noqa: B008
    ) -> LifecycleActionResponse:
        """Delete a BatchWorkflow custom resource."""
        ensure_namespace_access(principal, namespace)
        return service.delete_workflow(namespace, name)

    @router.post(
        "/api/v1/workflows/{namespace}/{name}/suspend",
        response_model=LifecycleActionResponse,
        responses=_COMMON_ERRORS,
        tags=["Lifecycle"],
    )
    def suspend_workflow(
        namespace: str,
        name: str,
        principal: Principal = Depends(control_wf),  # noqa: B008
    ) -> LifecycleActionResponse:
        """Pause scheduling of new stages for a BatchWorkflow (`spec.suspend=true`)."""
        ensure_namespace_access(principal, namespace)
        return service.set_suspend(namespace, name, suspend=True)

    @router.post(
        "/api/v1/workflows/{namespace}/{name}/resume",
        response_model=LifecycleActionResponse,
        responses=_COMMON_ERRORS,
        tags=["Lifecycle"],
    )
    def resume_workflow(
        namespace: str,
        name: str,
        principal: Principal = Depends(control_wf),  # noqa: B008
    ) -> LifecycleActionResponse:
        """Resume scheduling for a suspended BatchWorkflow (`spec.suspend=false`)."""
        ensure_namespace_access(principal, namespace)
        return service.set_suspend(namespace, name, suspend=False)

    @router.get(
        "/api/v1/workflows/{namespace}/{name}/dag",
        response_model=DAGTopologyResponse,
        responses=_COMMON_ERRORS,
        tags=["Workflows"],
    )
    def get_workflow_dag(
        namespace: str,
        name: str,
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> DAGTopologyResponse:
        """Return DAG nodes, edges, topological order, and execution levels."""
        ensure_namespace_access(principal, namespace)
        return service.get_dag(namespace, name)

    @router.get(
        "/api/v1/workflows/{namespace}/{name}/stages",
        response_model=StageListResponse,
        responses=_COMMON_ERRORS,
        tags=["Stages"],
    )
    def list_workflow_stages(
        namespace: str,
        name: str,
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> StageListResponse:
        """List all stages with dependency info, status, and attempt duration."""
        ensure_namespace_access(principal, namespace)
        return service.list_stages(namespace, name)

    @router.get(
        "/api/v1/workflows/{namespace}/{name}/stages/{stage_name}",
        response_model=StageDetailResponse,
        responses=_COMMON_ERRORS,
        tags=["Stages"],
    )
    def get_workflow_stage(
        namespace: str,
        name: str,
        stage_name: str,
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> StageDetailResponse:
        """Fetch detailed specification and execution status for a single stage."""
        ensure_namespace_access(principal, namespace)
        return service.get_stage(namespace, name, stage_name)

    @router.get(
        "/api/v1/workflows/{namespace}/{name}/attempts",
        response_model=AttemptHistoryResponse,
        responses=_COMMON_ERRORS,
        tags=["Execution"],
    )
    def list_workflow_attempts(
        namespace: str,
        name: str,
        stage_name: str | None = Query(default=None, min_length=1, max_length=63),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(
            default=api_settings.page_size_default,
            ge=1,
            le=api_settings.page_size_max,
        ),
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> AttemptHistoryResponse:
        """Return paginated stage attempt history reconstructed from real Jobs and Pods."""
        ensure_namespace_access(principal, namespace)
        return service.list_attempts(
            namespace,
            name,
            stage_name=stage_name,
            page=page,
            page_size=page_size,
        )

    @router.get(
        "/api/v1/workflows/{namespace}/{name}/events",
        response_model=WorkflowEventListResponse,
        responses=_COMMON_ERRORS,
        tags=["Execution"],
    )
    def list_workflow_events(
        namespace: str,
        name: str,
        page: int = Query(default=1, ge=1),
        page_size: int = Query(
            default=50,
            ge=1,
            le=api_settings.page_size_max,
        ),
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> WorkflowEventListResponse:
        """Return sanitized, paginated Kubernetes Event history for a workflow."""
        ensure_namespace_access(principal, namespace)
        return service.list_events(namespace, name, page=page, page_size=page_size)

    @router.get(
        "/api/v1/workflows/{namespace}/{name}/explanations",
        response_model=SchedulingExplanationResponse,
        responses=_COMMON_ERRORS,
        tags=["Execution"],
    )
    def get_workflow_explanations(
        namespace: str,
        name: str,
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> SchedulingExplanationResponse:
        """Return explainable scheduling reason codes for every stage."""
        ensure_namespace_access(principal, namespace)
        return service.get_explanations(namespace, name)

    @router.get(
        "/api/v1/workflows/{namespace}/{name}/timeline",
        response_model=FailureReplayTimelineResponse,
        responses=_COMMON_ERRORS,
        tags=["Execution"],
    )
    def get_workflow_timeline(
        namespace: str,
        name: str,
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> FailureReplayTimelineResponse:
        """Return chronological Failure Replay Timeline reconstructed from Kubernetes state."""
        ensure_namespace_access(principal, namespace)
        return service.get_timeline(namespace, name)

    @router.post(
        "/api/v1/workflows/{namespace}/{name}/stages/{stage_name}/approve",
        response_model=LifecycleActionResponse,
        responses=_COMMON_ERRORS,
        tags=["Lifecycle"],
    )
    def approve_stage(
        namespace: str,
        name: str,
        stage_name: str,
        principal: Principal = Depends(control_wf),  # noqa: B008
    ) -> LifecycleActionResponse:
        """Approve a stage paused at a human approval gate."""
        ensure_namespace_access(principal, namespace)
        return service.decide_stage_approval(namespace, name, stage_name, approve=True)

    @router.post(
        "/api/v1/workflows/{namespace}/{name}/stages/{stage_name}/reject",
        response_model=LifecycleActionResponse,
        responses=_COMMON_ERRORS,
        tags=["Lifecycle"],
    )
    def reject_stage(
        namespace: str,
        name: str,
        stage_name: str,
        principal: Principal = Depends(control_wf),  # noqa: B008
    ) -> LifecycleActionResponse:
        """Reject a stage paused at a human approval gate."""
        ensure_namespace_access(principal, namespace)
        return service.decide_stage_approval(namespace, name, stage_name, approve=False)

    return router


__all__ = ["build_api_router"]
