"""Resource-aware admission control policy for BatchWorkflow scheduling."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from workloadpilot.domain.models import BatchWorkflow
from workloadpilot.domain.validation import parse_cpu_millicores, parse_memory_bytes


class ClusterResourceBudget(BaseModel):
    """Configured CPU and memory budget available for WorkloadPilot stage admission."""

    model_config = ConfigDict(frozen=True)

    max_cpu_millicores: int = Field(ge=1)
    max_memory_bytes: int = Field(ge=1)
    used_cpu_millicores: int = Field(default=0, ge=0)
    used_memory_bytes: int = Field(default=0, ge=0)


class AdmissionDecision(BaseModel):
    """Explainable outcome of evaluating a workflow against a ClusterResourceBudget."""

    model_config = ConfigDict(frozen=True)

    admitted: bool
    reason_code: str
    explanation: str
    requested_cpu_millicores: int = Field(ge=0)
    requested_memory_bytes: int = Field(ge=0)
    available_cpu_millicores: int = Field(ge=0)
    available_memory_bytes: int = Field(ge=0)


def estimate_workflow_resources(
    workflow: BatchWorkflow,
    *,
    default_cpu_millicores: int = 100,
    default_memory_bytes: int = 128 * 1024 * 1024,
) -> tuple[int, int]:
    """Estimate peak concurrent CPU (millicores) and memory (bytes) for a workflow."""
    stage_requests: list[tuple[int, int]] = []
    for stage in workflow.spec.stages:
        cpu = default_cpu_millicores
        mem = default_memory_bytes
        if stage.resources and stage.resources.requests:
            if stage.resources.requests.cpu:
                cpu = parse_cpu_millicores(stage.resources.requests.cpu)
            if stage.resources.requests.memory:
                mem = parse_memory_bytes(stage.resources.requests.memory)
        stage_requests.append((cpu, mem))

    concurrency = min(len(stage_requests), workflow.spec.max_parallel_stages)
    peak_cpu = sum(sorted((c for c, _ in stage_requests), reverse=True)[:concurrency])
    peak_mem = sum(sorted((m for _, m in stage_requests), reverse=True)[:concurrency])
    return peak_cpu, peak_mem


def evaluate_resource_admission(
    workflow: BatchWorkflow,
    budget: ClusterResourceBudget,
) -> AdmissionDecision:
    """Defer scheduling with an explicit explanation when resource budget is insufficient."""
    req_cpu, req_mem = estimate_workflow_resources(workflow)
    avail_cpu = max(0, budget.max_cpu_millicores - budget.used_cpu_millicores)
    avail_mem = max(0, budget.max_memory_bytes - budget.used_memory_bytes)

    if req_cpu > avail_cpu and req_mem > avail_mem:
        return AdmissionDecision(
            admitted=False,
            reason_code="INSUFFICIENT_CPU_AND_MEMORY",
            explanation=(
                f"Deferred: requested {req_cpu}m CPU and {req_mem} bytes memory exceed "
                f"available {avail_cpu}m CPU and {avail_mem} bytes memory."
            ),
            requested_cpu_millicores=req_cpu,
            requested_memory_bytes=req_mem,
            available_cpu_millicores=avail_cpu,
            available_memory_bytes=avail_mem,
        )
    if req_cpu > avail_cpu:
        return AdmissionDecision(
            admitted=False,
            reason_code="INSUFFICIENT_CPU",
            explanation=(f"Deferred: requested {req_cpu}m CPU exceeds available {avail_cpu}m CPU."),
            requested_cpu_millicores=req_cpu,
            requested_memory_bytes=req_mem,
            available_cpu_millicores=avail_cpu,
            available_memory_bytes=avail_mem,
        )
    if req_mem > avail_mem:
        return AdmissionDecision(
            admitted=False,
            reason_code="INSUFFICIENT_MEMORY",
            explanation=(
                f"Deferred: requested {req_mem} bytes memory exceeds available "
                f"{avail_mem} bytes memory."
            ),
            requested_cpu_millicores=req_cpu,
            requested_memory_bytes=req_mem,
            available_cpu_millicores=avail_cpu,
            available_memory_bytes=avail_mem,
        )

    return AdmissionDecision(
        admitted=True,
        reason_code="RESOURCE_BUDGET_AVAILABLE",
        explanation=(
            f"Admitted: requested {req_cpu}m CPU / {req_mem} bytes memory fit within "
            f"available {avail_cpu}m CPU / {avail_mem} bytes memory."
        ),
        requested_cpu_millicores=req_cpu,
        requested_memory_bytes=req_mem,
        available_cpu_millicores=avail_cpu,
        available_memory_bytes=avail_mem,
    )


__all__ = [
    "AdmissionDecision",
    "ClusterResourceBudget",
    "estimate_workflow_resources",
    "evaluate_resource_admission",
]
