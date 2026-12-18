"""Pure Kubernetes Job and Pod observation helpers."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from enum import StrEnum

from kubernetes import client
from pydantic import BaseModel, ConfigDict

from workloadpilot.kubernetes.job_builder import LABEL_ATTEMPT, LABEL_STAGE
from workloadpilot.observability.logging import sanitize_message


class ObservedJobState(StrEnum):
    """Normalized execution state observed from a Kubernetes V1Job."""

    ACTIVE = "Active"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    UNKNOWN = "Unknown"


class JobObservation(BaseModel):
    """Normalized status snapshot extracted from a Kubernetes V1Job."""

    model_config = ConfigDict(frozen=True)

    job_name: str
    namespace: str
    stage_name: str | None = None
    attempt: int | None = None
    state: ObservedJobState
    active_count: int = 0
    succeeded_count: int = 0
    failed_count: int = 0
    start_time: datetime | None = None
    completion_time: datetime | None = None
    reason: str | None = None
    message: str | None = None


class PodTerminationObservation(BaseModel):
    """Container exit/termination details extracted from a Job Pod."""

    model_config = ConfigDict(frozen=True)

    pod_name: str
    exit_code: int | None = None
    reason: str | None = None
    message: str | None = None


def _normalize_k8s_time(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _parse_int_label(raw: str | None) -> int | None:
    if raw is None:
        return None
    try:
        parsed = int(raw)
    except ValueError:
        return None
    return parsed if parsed >= 1 else None


def _sanitized_optional(text: str | None) -> str | None:
    return sanitize_message(text) if text is not None else None


def observe_job(job: client.V1Job) -> JobObservation:
    """Inspect a V1Job and return a normalized JobObservation."""
    metadata = job.metadata
    job_name = metadata.name if metadata and metadata.name else ""
    namespace = metadata.namespace if metadata and metadata.namespace else "default"
    labels = dict(metadata.labels or {}) if metadata else {}

    stage_name = labels.get(LABEL_STAGE)
    attempt = _parse_int_label(labels.get(LABEL_ATTEMPT))

    status = job.status
    if status is None:
        return JobObservation(
            job_name=job_name,
            namespace=namespace,
            stage_name=stage_name,
            attempt=attempt,
            state=ObservedJobState.UNKNOWN,
        )

    active = int(status.active or 0)
    succeeded = int(status.succeeded or 0)
    failed = int(status.failed or 0)

    state = ObservedJobState.UNKNOWN
    reason: str | None = None
    message: str | None = None

    for cond in status.conditions or []:
        if cond.status == "True" and cond.type == "Complete":
            state = ObservedJobState.SUCCEEDED
            reason = cond.reason or "JobComplete"
            message = _sanitized_optional(cond.message)
            break
        if cond.status == "True" and cond.type == "Failed":
            state = ObservedJobState.FAILED
            reason = cond.reason or "JobFailed"
            message = _sanitized_optional(cond.message)
            break

    if state == ObservedJobState.UNKNOWN:
        if succeeded > 0:
            state = ObservedJobState.SUCCEEDED
            reason = "JobSucceeded"
        elif failed > 0 and active == 0:
            state = ObservedJobState.FAILED
            reason = "JobFailed"
        elif active > 0:
            state = ObservedJobState.ACTIVE
            reason = "JobActive"

    return JobObservation(
        job_name=job_name,
        namespace=namespace,
        stage_name=stage_name,
        attempt=attempt,
        state=state,
        active_count=active,
        succeeded_count=succeeded,
        failed_count=failed,
        start_time=_normalize_k8s_time(status.start_time),
        completion_time=_normalize_k8s_time(status.completion_time),
        reason=reason,
        message=message,
    )


def _extract_container_observation(
    pod_name: str,
    statuses: Sequence[client.V1ContainerStatus],
) -> PodTerminationObservation | None:
    target = next((cs for cs in statuses if cs.name == "stage"), statuses[0])
    if target.state and target.state.terminated:
        term = target.state.terminated
        return PodTerminationObservation(
            pod_name=pod_name,
            exit_code=term.exit_code,
            reason=term.reason,
            message=_sanitized_optional(term.message),
        )
    if target.state and target.state.waiting:
        wait = target.state.waiting
        return PodTerminationObservation(
            pod_name=pod_name,
            reason=wait.reason,
            message=_sanitized_optional(wait.message),
        )
    if target.last_state and target.last_state.terminated:
        term = target.last_state.terminated
        return PodTerminationObservation(
            pod_name=pod_name,
            exit_code=term.exit_code,
            reason=term.reason,
            message=_sanitized_optional(term.message),
        )
    return None


def observe_pod_termination(pod: client.V1Pod) -> PodTerminationObservation:
    """Extract exit code, reason, and sanitized message from a Job Pod."""
    pod_name = pod.metadata.name if pod.metadata and pod.metadata.name else ""
    status = pod.status
    if status is None:
        return PodTerminationObservation(pod_name=pod_name)

    if status.container_statuses:
        obs = _extract_container_observation(pod_name, status.container_statuses)
        if obs is not None:
            return obs

    if status.init_container_statuses:
        init_obs = _extract_container_observation(pod_name, status.init_container_statuses)
        if init_obs is not None:
            return init_obs

    return PodTerminationObservation(
        pod_name=pod_name,
        reason=status.reason,
        message=_sanitized_optional(status.message),
    )


def select_latest_pod_termination(pods: Sequence[client.V1Pod]) -> PodTerminationObservation | None:
    """Select the most informative PodTerminationObservation from a Job's Pods."""
    if not pods:
        return None
    observations = [observe_pod_termination(pod) for pod in pods]
    for obs in reversed(observations):
        if obs.exit_code is not None or obs.reason is not None:
            return obs
    return observations[-1]


__all__ = [
    "JobObservation",
    "ObservedJobState",
    "PodTerminationObservation",
    "observe_job",
    "observe_pod_termination",
    "select_latest_pod_termination",
]
