from datetime import UTC, datetime

from workloadpilot.operator.probes import OperatorHealthState


def test_initial_state_is_not_alive_or_ready() -> None:
    state = OperatorHealthState()

    assert state.liveness_status() == {
        "alive": True,
        "started": False,
        "shuttingDown": False,
        "startedAt": None,
    }
    assert state.readiness_status() == {
        "ready": False,
        "started": False,
        "shuttingDown": False,
        "recoveryCompleted": False,
        "leader": True,
        "coordinationMode": "standalone",
        "inFlightReconciles": 0,
        "runningWorkflows": 0,
        "queuedWorkflows": 0,
        "reconcileCount": 0,
        "lastReconcileAt": None,
        "lastRecoveryAt": None,
        "lastError": None,
    }


def test_mark_started_sets_started_and_ready() -> None:
    state = OperatorHealthState()

    state.mark_started()

    assert state.started is True
    assert state.ready is True
    assert state.shutting_down is False
    assert isinstance(state.started_at, datetime)
    assert state.started_at.tzinfo == UTC
    assert state.readiness_status()["ready"] is True
    assert state.last_error is None


def test_mark_started_can_start_not_ready() -> None:
    state = OperatorHealthState()

    state.mark_started(ready=False)

    assert state.started is True
    assert state.ready is False
    assert state.readiness_status()["ready"] is False


def test_mark_shutting_down_disables_readiness() -> None:
    state = OperatorHealthState()
    state.mark_started()

    state.mark_shutting_down()

    assert state.shutting_down is True
    assert state.ready is False
    assert state.liveness_status()["alive"] is False
    assert state.readiness_status()["ready"] is False


def test_record_reconcile_success_updates_count_and_timestamp() -> None:
    state = OperatorHealthState()
    state.record_reconcile_error("temporary failure")

    state.record_reconcile_success()

    assert state.reconcile_count == 1
    assert isinstance(state.last_reconcile_at, datetime)
    assert state.last_reconcile_at.tzinfo == UTC
    assert state.last_error is None
    assert state.readiness_status()["reconcileCount"] == 1


def test_record_multiple_reconcile_successes_increments_count() -> None:
    state = OperatorHealthState()

    state.record_reconcile_success()
    state.record_reconcile_success()
    state.record_reconcile_success()

    assert state.reconcile_count == 3


def test_record_reconcile_error_preserves_error_message() -> None:
    state = OperatorHealthState()

    state.record_reconcile_error("Kubernetes API unavailable")

    assert state.last_error == "Kubernetes API unavailable"
    assert state.readiness_status()["lastError"] == ("Kubernetes API unavailable")


def test_success_clears_previous_reconcile_error() -> None:
    state = OperatorHealthState()
    state.record_reconcile_error("previous error")

    state.record_reconcile_success()

    assert state.last_error is None


def test_startup_clears_previous_error() -> None:
    state = OperatorHealthState()
    state.record_reconcile_error("startup failure")

    state.mark_started()

    assert state.last_error is None
    assert state.readiness_status()["ready"] is True


def test_shutdown_state_is_reflected_in_readiness_payload() -> None:
    state = OperatorHealthState()
    state.mark_started()
    state.record_reconcile_success()
    state.mark_shutting_down()

    status = state.readiness_status()

    assert status["ready"] is False
    assert status["started"] is True
    assert status["shuttingDown"] is True
    assert status["reconcileCount"] == 1
    assert status["lastReconcileAt"] is not None
