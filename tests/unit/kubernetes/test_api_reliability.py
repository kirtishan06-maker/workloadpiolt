"""Unit tests for M08 Kubernetes API reliability, retries, and status merging."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from unittest.mock import MagicMock

import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException
from urllib3.exceptions import ReadTimeoutError

from workloadpilot.domain import (
    StagePhase,
    StageStatus,
    StatusCondition,
    WorkflowPhase,
    WorkflowStatus,
)
from workloadpilot.kubernetes import (
    KubernetesConflictError,
    KubernetesConnectionError,
    KubernetesPermissionError,
    KubernetesRateLimitError,
    KubernetesTimeoutError,
    KubernetesTransientError,
    OfficialKubernetesAdapter,
    RetryConfig,
    build_workflow_status_patch,
    compute_api_retry_delay,
    execute_with_retry,
    make_condition,
    merge_status_conditions,
    merge_workflow_statuses,
    parse_retry_after_header,
)


def test_parse_retry_after_seconds_and_http_date() -> None:
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
    assert parse_retry_after_header({"Retry-After": "7"}, now=now) == 7.0
    assert parse_retry_after_header({"retry-after": "2.5"}, now=now) == 2.5
    future_hdr = format_datetime(now + timedelta(seconds=12), usegmt=True)
    parsed = parse_retry_after_header({"Retry-After": future_hdr}, now=now)
    assert parsed is not None and 11.0 <= parsed <= 13.0
    assert parse_retry_after_header({"Retry-After": "invalid"}, now=now) is None
    assert parse_retry_after_header({"Retry-After": "-3"}, now=now) is None
    assert parse_retry_after_header(None, now=now) is None


def test_compute_api_retry_delay_bounds_and_retry_after() -> None:
    cfg = RetryConfig(
        max_attempts=4,
        base_delay_seconds=1.0,
        max_delay_seconds=5.0,
        backoff_factor=2.0,
        jitter_ratio=0.0,
    )
    assert compute_api_retry_delay(1, cfg) == 1.0
    assert compute_api_retry_delay(2, cfg) == 2.0
    assert compute_api_retry_delay(5, cfg) == 5.0
    assert compute_api_retry_delay(1, cfg, retry_after_seconds=4.0) == 4.0
    assert compute_api_retry_delay(1, cfg, retry_after_seconds=99.0) == 5.0


def test_execute_with_retry_retries_transient_and_respects_non_retryable() -> None:
    sleeps: list[float] = []
    retries: list[tuple[str, str, int]] = []
    cfg = RetryConfig(
        max_attempts=3,
        base_delay_seconds=0.5,
        max_delay_seconds=10.0,
        jitter_ratio=0.0,
    )

    calls = 0

    def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise KubernetesRateLimitError("rate limited", retry_after_seconds=2.0)
        if calls == 2:
            raise KubernetesTransientError("server error", status_code=503)
        return "ok"

    result = execute_with_retry(
        "get_workflow",
        flaky,
        retry_config=cfg,
        sleep=sleeps.append,
        on_retry=lambda op, code, attempt, _delay: retries.append((op, code, attempt)),
    )
    assert result == "ok"
    assert sleeps == [2.0, 1.0]
    assert retries == [
        ("get_workflow", "KUBERNETES_RATE_LIMITED", 1),
        ("get_workflow", "KUBERNETES_TRANSIENT_ERROR", 2),
    ]

    non_retry_calls = 0

    def forbidden() -> None:
        nonlocal non_retry_calls
        non_retry_calls += 1
        raise KubernetesPermissionError("forbidden")

    with pytest.raises(KubernetesPermissionError):
        execute_with_retry("get_workflow", forbidden, retry_config=cfg, sleep=sleeps.append)
    assert non_retry_calls == 1


def test_adapter_retries_429_5xx_timeout_connection_but_not_409_patch() -> None:
    custom_api = MagicMock()
    batch_api = MagicMock()
    core_api = MagicMock()
    sleeps: list[float] = []
    retry_events: list[str] = []

    adapter = OfficialKubernetesAdapter(
        batch_v1=batch_api,
        custom_objects=custom_api,
        core_v1=core_api,
        retry_config=RetryConfig(
            max_attempts=3,
            base_delay_seconds=0.1,
            max_delay_seconds=5.0,
            jitter_ratio=0.0,
        ),
        sleep=sleeps.append,
        on_retry=lambda _op, reason, _attempt, _delay: retry_events.append(reason),
    )

    err_429 = ApiException(status=429, reason="TooManyRequests")
    err_429.headers = {"Retry-After": "1"}
    custom_api.get_namespaced_custom_object.side_effect = [
        err_429,
        ReadTimeoutError(MagicMock(), "/apis", "timed out"),
        {"metadata": {"name": "wf-1"}},
    ]
    wf = adapter.get_workflow("default", "wf-1")
    assert wf == {"metadata": {"name": "wf-1"}}
    assert sleeps == [1.0, 0.2]
    assert retry_events == ["KUBERNETES_RATE_LIMITED", "KUBERNETES_TIMEOUT"]

    batch_api.list_namespaced_job.side_effect = [
        ConnectionError("connection reset"),
        client.V1JobList(items=[]),
    ]
    assert adapter.list_workflow_jobs("default", "wf-1") == []

    # 409 on status patch must NOT be blindly retried (reconciler must re-read & merge)
    custom_api.patch_namespaced_custom_object_status.side_effect = ApiException(
        status=409, reason="Conflict"
    )
    with pytest.raises(KubernetesConflictError):
        adapter.patch_workflow_status("default", "wf-1", {"status": {"phase": "Running"}})
    assert custom_api.patch_namespaced_custom_object_status.call_count == 1

    # Persistent connection error surfaces as KubernetesConnectionError
    batch_api.list_namespaced_job.side_effect = ConnectionError("down")
    with pytest.raises(KubernetesConnectionError):
        adapter.list_workflow_jobs("default", "wf-1")

    # Persistent timeout surfaces as KubernetesTimeoutError
    core_api.list_namespaced_pod.side_effect = TimeoutError("slow")
    with pytest.raises(KubernetesTimeoutError):
        adapter.list_job_pods("default", "wf-1-s-a1")


def test_status_patch_includes_resource_version_and_omits_empty_conditions() -> None:
    empty_cond_status = WorkflowStatus(phase=WorkflowPhase.PENDING, observed_generation=2)
    patch_no_rv = build_workflow_status_patch(empty_cond_status)
    assert "conditions" not in patch_no_rv["status"]
    assert "metadata" not in patch_no_rv

    patch_with_rv = build_workflow_status_patch(empty_cond_status, resource_version="42")
    assert patch_with_rv["metadata"] == {"resourceVersion": "42"}

    cond = make_condition("Queued", "True", reason="ConcurrencyLimitReached", message="full")
    with_cond = empty_cond_status.model_copy(update={"conditions": [cond]})
    patch_cond = build_workflow_status_patch(with_cond, resource_version="43")
    assert len(patch_cond["status"]["conditions"]) == 1
    assert patch_cond["status"]["conditions"][0]["type"] == "Queued"


def test_merge_status_conditions_and_workflow_statuses_preserve_history() -> None:
    t1 = datetime(2026, 12, 18, 10, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 18, 10, 5, 0, tzinfo=UTC)

    existing = [
        StatusCondition(
            type="Queued",
            status="True",
            reason="ConcurrencyLimitReached",
            last_transition_time=t1,
            observed_generation=1,
        )
    ]
    same_status = merge_status_conditions(
        existing,
        [StatusCondition(type="Queued", status="True", reason="StillFull")],
        observed_generation=2,
        now=t2,
    )
    assert same_status[0].last_transition_time == t1
    assert same_status[0].observed_generation == 2

    flipped = merge_status_conditions(
        existing,
        [StatusCondition(type="Queued", status="False", reason="CapacityAvailable")],
        observed_generation=2,
        now=t2,
    )
    assert flipped[0].last_transition_time == t2

    latest = WorkflowStatus(
        phase=WorkflowPhase.RUNNING,
        observed_generation=3,
        started_at=t1,
        stages={
            "extract": StageStatus(
                phase=StagePhase.SUCCEEDED,
                attempts=2,
                started_at=t1,
                finished_at=t2,
                current_job_name="wf-extract-a2",
            )
        },
        conditions=existing,
    )
    stale_desired = WorkflowStatus(
        phase=WorkflowPhase.RUNNING,
        observed_generation=2,
        started_at=t2,
        stages={
            "extract": StageStatus(
                phase=StagePhase.RUNNING,
                attempts=1,
                started_at=t2,
            )
        },
    )
    merged = merge_workflow_statuses(latest, stale_desired, now=t2)
    assert merged.observed_generation == 3
    assert merged.started_at == t1
    assert merged.stages["extract"].phase == StagePhase.SUCCEEDED
    assert merged.stages["extract"].attempts == 2
    assert len(merged.conditions) == 1
