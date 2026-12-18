"""Unit tests for Kopf operator lifecycle and resource handlers."""

from __future__ import annotations

from collections.abc import Generator
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import kopf
import pytest

from workloadpilot.operator.handlers import (
    OPERATOR_FINALIZER,
    WORKFLOW_PLURAL,
    apply_kopf_settings,
    configure_operator_runtime,
    get_operator_runtime,
    on_cleanup,
    on_create,
    on_delete,
    on_job_event,
    on_resume,
    on_startup,
    on_timer,
    on_update,
    probe_healthz,
    probe_readyz,
)
from workloadpilot.operator.probes import OperatorHealthState


@pytest.fixture
def handler_runtime() -> Generator[tuple[MagicMock, OperatorHealthState], None, None]:
    """Provide an isolated configured runtime for each handler test."""
    runtime = get_operator_runtime()
    previous_settings = runtime.settings
    runtime.reset()

    reconciler = MagicMock()
    reconciler.reconcile.return_value = SimpleNamespace(
        workflow_status=SimpleNamespace(phase=SimpleNamespace(value="Running")),
        events=(),
    )
    reconciler.handle_delete.return_value = ("job-one", "job-two")
    reconciler.handle_child_job_event.return_value = None

    health = OperatorHealthState()
    configure_operator_runtime(reconciler=reconciler, health=health)

    try:
        yield reconciler, health
    finally:
        runtime.reset()
        runtime.settings = previous_settings


@pytest.fixture
def workflow_body() -> dict[str, object]:
    return {
        "apiVersion": "workflows.workloadpilot.dev/v1alpha1",
        "kind": "BatchWorkflow",
        "metadata": {"name": "handler-demo", "namespace": "default"},
        "spec": {"stages": []},
    }


@pytest.mark.unit
def test_workflow_plural_and_finalizer_constants() -> None:
    assert WORKFLOW_PLURAL == "batchworkflows"
    assert OPERATOR_FINALIZER == "workflows.workloadpilot.dev/finalizer"


@pytest.mark.unit
def test_apply_kopf_settings() -> None:
    from workloadpilot.config import get_settings

    settings = get_settings()
    kopf_settings = kopf.OperatorSettings()

    apply_kopf_settings(kopf_settings, settings)

    assert kopf_settings.persistence.finalizer == OPERATOR_FINALIZER
    assert kopf_settings.posting.enabled is True
    assert kopf_settings.posting.reporting_component == "workloadpilot-operator"
    assert kopf_settings.peering.name == settings.operator.peering_name
    assert kopf_settings.peering.standalone is (not settings.operator.leader_election_enabled)


@pytest.mark.unit
def test_startup_initializes_runtime_and_readiness(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
) -> None:
    reconciler, health = handler_runtime
    settings = kopf.OperatorSettings()

    cast(Any, on_startup)(settings)

    reconciler.assert_not_called()
    assert health.liveness_status()["alive"] is True
    assert health.readiness_status()["ready"] is True
    assert settings.persistence.finalizer == OPERATOR_FINALIZER


@pytest.mark.unit
def test_cleanup_marks_operator_not_ready(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
) -> None:
    _, health = handler_runtime
    health.mark_started(ready=True)

    cast(Any, on_cleanup)()

    assert health.readiness_status()["ready"] is False
    assert health.liveness_status()["alive"] is False


@pytest.mark.unit
def test_health_and_readiness_probe_payloads(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
) -> None:
    _, health = handler_runtime
    health.mark_started(ready=True)

    health_payload = cast(Any, probe_healthz)()
    ready_payload = cast(Any, probe_readyz)()

    assert health_payload["alive"] is True
    assert ready_payload["ready"] is True

    health.mark_shutting_down()

    ready_payload = cast(Any, probe_readyz)()
    assert ready_payload["ready"] is False


@pytest.mark.unit
@pytest.mark.parametrize(
    ("handler", "trigger"),
    [
        (on_create, "create"),
        (on_update, "update"),
        (on_resume, "resume"),
        (on_timer, "timer"),
    ],
)
def test_workflow_handlers_reconcile_with_correct_trigger(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
    workflow_body: dict[str, object],
    handler: object,
    trigger: str,
) -> None:
    reconciler, health = handler_runtime

    result = cast(Any, handler)(body=workflow_body)

    assert result == {"phase": "Running"}
    reconciler.reconcile.assert_called_once_with(workflow_body, trigger=trigger)
    assert health.reconcile_count == 1


@pytest.mark.unit
def test_workflow_handler_uses_explicit_name_and_namespace(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
    workflow_body: dict[str, object],
) -> None:
    reconciler, _ = handler_runtime

    cast(Any, on_create)(
        body=workflow_body,
        name="explicit-name",
        namespace="custom-namespace",
    )

    reconciler.reconcile.assert_called_once_with(
        workflow_body,
        trigger="create",
    )


@pytest.mark.unit
def test_delete_handler_returns_deleted_job_names(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
    workflow_body: dict[str, object],
) -> None:
    reconciler, _ = handler_runtime

    result = cast(Any, on_delete)(body=workflow_body)

    assert result == {"deletedJobs": ["job-one", "job-two"]}
    reconciler.handle_delete.assert_called_once_with(workflow_body)


@pytest.mark.unit
def test_job_event_handler_delegates_to_reconciler(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
) -> None:
    reconciler, health = handler_runtime
    reconciler.handle_child_job_event.return_value = SimpleNamespace()

    job_body = {"metadata": {"name": "prepare-job", "namespace": "default"}}

    cast(Any, on_job_event)(body=job_body)

    reconciler.handle_child_job_event.assert_called_once_with(job_body)
    assert health.reconcile_count == 1


@pytest.mark.unit
def test_job_event_without_parent_result_does_not_increment_success_count(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
) -> None:
    reconciler, health = handler_runtime
    reconciler.handle_child_job_event.return_value = None

    cast(Any, on_job_event)(body={"metadata": {"name": "unrelated-job", "namespace": "default"}})

    assert health.reconcile_count == 0


@pytest.mark.unit
def test_workflow_handler_emits_reconcile_events(
    handler_runtime: tuple[MagicMock, OperatorHealthState],
    workflow_body: dict[str, object],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from workloadpilot.operator.reconciler import ReconcileEvent

    reconciler, _ = handler_runtime
    event = ReconcileEvent(
        type="Normal",
        reason="StageScheduled",
        message="Stage prepare scheduled",
    )
    reconciler.reconcile.return_value.events = (event,)

    emitted: list[dict[str, object]] = []

    def capture_event(
        body: object,
        *,
        type: str,
        reason: str,
        message: str,
    ) -> None:
        emitted.append(
            {
                "body": body,
                "type": type,
                "reason": reason,
                "message": message,
            }
        )

    monkeypatch.setattr(kopf, "event", capture_event)

    cast(Any, on_create)(body=workflow_body)

    assert len(emitted) == 1
    assert emitted[0]["reason"] == "StageScheduled"
    assert emitted[0]["type"] == "Normal"
