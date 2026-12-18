"""Pydantic v2 request and response schemas for the WorkloadPilot FastAPI backend."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from workloadpilot.domain import (
    StagePhase,
    StageStatus,
    StatusCondition,
    WorkflowMetadata,
    WorkflowPhase,
    WorkflowSpec,
    WorkflowStage,
    WorkflowStatus,
)


class ApiModel(BaseModel):
    """Base schema with strict extra-field rejection and camelCase-friendly JSON output."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class ErrorDetail(ApiModel):
    """Structured error item included in API error responses."""

    code: str
    message: str
    field: str | None = None


class ErrorResponse(ApiModel):
    """Standard error envelope returned across all API endpoints."""

    code: str
    message: str
    request_id: str | None = None
    details: list[ErrorDetail] = Field(default_factory=list)


class HealthResponse(ApiModel):
    """Liveness probe response."""

    status: Literal["ok"] = "ok"
    service: str = "workloadpilot-api"
    timestamp: datetime


class ReadinessResponse(ApiModel):
    """Readiness probe response backed by real Kubernetes API connectivity."""

    ready: bool
    kubernetes_reachable: bool
    message: str
    timestamp: datetime


class WorkflowCreateRequest(ApiModel):
    """Request body for creating a new BatchWorkflow custom resource."""

    metadata: WorkflowMetadata
    spec: WorkflowSpec


class WorkflowSummary(ApiModel):
    """Compact BatchWorkflow summary for paginated list views."""

    name: str
    namespace: str
    uid: str | None = None
    generation: int | None = None
    observed_generation: int | None = None
    phase: WorkflowPhase
    suspend: bool = False
    queued: bool = False
    stage_count: int = 0
    active_stages: int = 0
    succeeded_stages: int = 0
    failed_stages: int = 0
    message: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    created_at: datetime | None = None
    labels: dict[str, str] = Field(default_factory=dict)


class WorkflowListResponse(ApiModel):
    """Paginated list of BatchWorkflow summaries."""

    items: list[WorkflowSummary]
    total: int = Field(ge=0)
    page: int = Field(ge=1)
    page_size: int = Field(ge=1)
    has_next: bool


class DAGNode(ApiModel):
    """Graph node representing a single workflow stage and its execution state."""

    id: str
    stage_name: str
    level: int = Field(ge=0)
    depends_on: list[str] = Field(default_factory=list)
    phase: StagePhase
    attempts: int = Field(default=0, ge=0)
    current_job_name: str | None = None


class DAGEdge(ApiModel):
    """Directed dependency edge from upstream stage to downstream stage."""

    id: str
    source: str
    target: str


class DAGTopologyResponse(ApiModel):
    """DAG topology generated directly from the M04 WorkflowDAG engine."""

    workflow_name: str
    namespace: str
    topological_order: list[str]
    execution_levels: list[list[str]]
    nodes: list[DAGNode]
    edges: list[DAGEdge]


class StageDetailResponse(ApiModel):
    """Detailed view of a single workflow stage specification and observed status."""

    workflow_name: str
    namespace: str
    spec: WorkflowStage
    status: StageStatus
    dependencies: list[str] = Field(default_factory=list)
    dependents: list[str] = Field(default_factory=list)
    attempt_duration_seconds: float | None = None


class StageListResponse(ApiModel):
    """Collection of stage details for a workflow."""

    workflow_name: str
    namespace: str
    items: list[StageDetailResponse]


class WorkflowDetailResponse(ApiModel):
    """Full BatchWorkflow detail combining metadata, spec, status, conditions, and DAG levels."""

    api_version: str
    kind: str
    metadata: WorkflowMetadata
    spec: WorkflowSpec
    status: WorkflowStatus
    conditions: list[StatusCondition] = Field(default_factory=list)
    execution_levels: list[list[str]] = Field(default_factory=list)
    queued: bool = False
    created_at: datetime | None = None


class AttemptRecord(ApiModel):
    """Single stage execution attempt reconstructed from actual Kubernetes Jobs and Pods."""

    stage_name: str
    attempt: int = Field(ge=1)
    job_name: str
    state: str
    active_count: int = Field(default=0, ge=0)
    succeeded_count: int = Field(default=0, ge=0)
    failed_count: int = Field(default=0, ge=0)
    start_time: datetime | None = None
    completion_time: datetime | None = None
    duration_seconds: float | None = None
    exit_code: int | None = None
    reason: str | None = None
    message: str | None = None


class AttemptHistoryResponse(ApiModel):
    """Paginated execution attempt history reconstructed from Kubernetes state."""

    workflow_name: str
    namespace: str
    items: list[AttemptRecord]
    total: int = Field(ge=0)
    page: int = Field(ge=1)
    page_size: int = Field(ge=1)
    has_next: bool


class WorkflowEventItem(ApiModel):
    """Sanitized Kubernetes Event associated with a BatchWorkflow."""

    type: str
    reason: str
    message: str
    count: int = Field(default=1, ge=1)
    timestamp: datetime | None = None
    source: str | None = None


class WorkflowEventListResponse(ApiModel):
    """Paginated event history for a BatchWorkflow."""

    workflow_name: str
    namespace: str
    items: list[WorkflowEventItem]
    total: int = Field(ge=0)
    page: int = Field(ge=1)
    page_size: int = Field(ge=1)
    has_next: bool


class LifecycleActionResponse(ApiModel):
    """Response returned by workflow lifecycle endpoints (suspend, resume, delete)."""

    workflow_name: str
    namespace: str
    action: Literal["suspend", "resume", "delete", "approve", "reject"]
    applied: bool = True
    message: str
    phase: WorkflowPhase | None = None


class SchedulingExplanationItem(ApiModel):
    """Explainable scheduling decision for a single workflow stage."""

    stage_name: str
    phase: StagePhase
    reason_code: str
    explanation: str
    blocking_dependencies: list[str] = Field(default_factory=list)
    next_retry_at: datetime | None = None
    attempts: int = 0


class SchedulingExplanationResponse(ApiModel):
    """Explainable scheduler report for a BatchWorkflow."""

    workflow_name: str
    namespace: str
    decisions: list[SchedulingExplanationItem]


class TimelineEntry(ApiModel):
    """Single chronological event in a reconstructed Failure Replay Timeline."""

    timestamp: datetime | None = None
    kind: Literal["attempt_started", "attempt_succeeded", "attempt_failed", "event"]
    stage_name: str | None = None
    attempt: int | None = None
    job_name: str | None = None
    reason: str
    message: str
    exit_code: int | None = None


class FailureReplayTimelineResponse(ApiModel):
    """Chronological replay reconstructed from persisted Kubernetes Jobs, Pods, and Events."""

    workflow_name: str
    namespace: str
    entries: list[TimelineEntry]


class OverviewStatsResponse(ApiModel):
    """Cluster-wide (or namespace-scoped) operational overview statistics."""

    namespace: str | None = None
    total_workflows: int = Field(ge=0)
    pending_workflows: int = Field(ge=0)
    queued_workflows: int = Field(ge=0)
    running_workflows: int = Field(ge=0)
    succeeded_workflows: int = Field(ge=0)
    failed_workflows: int = Field(ge=0)
    suspended_workflows: int = Field(ge=0)
    cancelled_workflows: int = Field(ge=0)
    active_stages: int = Field(ge=0)
    succeeded_stages: int = Field(ge=0)
    failed_stages: int = Field(ge=0)
    by_phase: dict[str, int] = Field(default_factory=dict)
    raw_metadata: dict[str, Any] = Field(default_factory=dict)


__all__ = [
    "ApiModel",
    "AttemptHistoryResponse",
    "AttemptRecord",
    "DAGEdge",
    "DAGNode",
    "DAGTopologyResponse",
    "ErrorDetail",
    "ErrorResponse",
    "FailureReplayTimelineResponse",
    "HealthResponse",
    "LifecycleActionResponse",
    "OverviewStatsResponse",
    "ReadinessResponse",
    "SchedulingExplanationItem",
    "SchedulingExplanationResponse",
    "StageDetailResponse",
    "StageListResponse",
    "TimelineEntry",
    "WorkflowCreateRequest",
    "WorkflowDetailResponse",
    "WorkflowEventItem",
    "WorkflowEventListResponse",
    "WorkflowListResponse",
    "WorkflowSummary",
]
