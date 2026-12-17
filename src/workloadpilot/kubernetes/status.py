"""Status subresource serialization and parsing helpers for BatchWorkflow CRs."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from workloadpilot.domain import BatchWorkflow, WorkflowStatus


def build_workflow_status_patch(status: WorkflowStatus) -> dict[str, Any]:
    """Serialize a domain WorkflowStatus into a Kubernetes `.status` merge-patch body."""
    return {
        "status": status.model_dump(by_alias=True, exclude_none=True, mode="json"),
    }


def parse_workflow_status(raw_workflow: Mapping[str, Any]) -> WorkflowStatus | None:
    """Parse the `.status` section of a raw BatchWorkflow custom object into WorkflowStatus."""
    raw_status = raw_workflow.get("status")
    if raw_status is None:
        return None
    return WorkflowStatus.model_validate(raw_status)


def parse_batch_workflow(raw_workflow: Mapping[str, Any]) -> BatchWorkflow:
    """Validate and convert a raw Kubernetes BatchWorkflow dict into a BatchWorkflow model."""
    return BatchWorkflow.model_validate(raw_workflow)


__all__ = [
    "build_workflow_status_patch",
    "parse_batch_workflow",
    "parse_workflow_status",
]
