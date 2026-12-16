"""Domain enumerations for BatchWorkflow specifications and runtime status."""

from enum import StrEnum


class WorkflowPhase(StrEnum):
    """Lifecycle phase of a BatchWorkflow resource."""

    PENDING = "Pending"
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    SUSPENDED = "Suspended"
    CANCELLED = "Cancelled"


class StagePhase(StrEnum):
    """Lifecycle phase of an individual workflow stage."""

    PENDING = "Pending"
    READY = "Ready"
    RUNNING = "Running"
    RETRYING = "Retrying"
    WAITING_APPROVAL = "WaitingApproval"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    SKIPPED = "Skipped"


class FailurePolicy(StrEnum):
    """Policy governing workflow execution when a stage fails permanently."""

    FAIL_FAST = "FailFast"
    CONTINUE_INDEPENDENT = "ContinueIndependent"


class PullPolicy(StrEnum):
    """Container image pull policy for stage workloads."""

    IF_NOT_PRESENT = "IfNotPresent"
    ALWAYS = "Always"
    NEVER = "Never"


__all__ = [
    "FailurePolicy",
    "PullPolicy",
    "StagePhase",
    "WorkflowPhase",
]
