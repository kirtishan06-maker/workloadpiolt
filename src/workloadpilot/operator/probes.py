"""Operator liveness and readiness probe state tracking."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from threading import Condition, Lock
from typing import Any


@dataclass(slots=True)
class OperatorHealthState:
    """Thread-safe health, readiness, leadership, and shutdown drain state."""

    started: bool = False
    ready: bool = False
    shutting_down: bool = False
    recovery_completed: bool = False
    leader: bool = True
    coordination_mode: str = "standalone"
    started_at: datetime | None = None
    last_reconcile_at: datetime | None = None
    last_recovery_at: datetime | None = None
    last_error: str | None = None
    reconcile_count: int = 0
    in_flight_reconciles: int = 0
    running_workflows: int = 0
    queued_workflows: int = 0
    _lock: Lock = field(default_factory=Lock, repr=False)
    _drain_cond: Condition = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self._drain_cond = Condition(self._lock)

    def mark_started(self, *, ready: bool = True) -> None:
        """Record operator startup completion."""
        now = datetime.now(UTC)
        with self._lock:
            self.started = True
            self.ready = ready
            self.shutting_down = False
            self.started_at = now
            self.last_error = None

    def mark_recovery_completed(self) -> None:
        """Record completion of the startup recovery sweep."""
        now = datetime.now(UTC)
        with self._lock:
            self.recovery_completed = True
            self.last_recovery_at = now

    def set_leader_status(self, *, is_leader: bool, mode: str) -> None:
        """Update active-reconciler leadership status."""
        with self._lock:
            self.leader = is_leader
            self.coordination_mode = mode

    def set_concurrency_counts(self, *, running: int, queued: int) -> None:
        """Record latest observed global workflow concurrency counts."""
        with self._lock:
            self.running_workflows = max(0, running)
            self.queued_workflows = max(0, queued)

    def begin_reconcile(self) -> bool:
        """Track an active reconciliation; return False if operator is shutting down."""
        with self._lock:
            if self.shutting_down:
                return False
            self.in_flight_reconciles += 1
            return True

    def end_reconcile(self) -> None:
        """Mark an active reconciliation complete and notify shutdown waiters."""
        with self._drain_cond:
            if self.in_flight_reconciles > 0:
                self.in_flight_reconciles -= 1
            if self.in_flight_reconciles == 0:
                self._drain_cond.notify_all()

    def wait_for_in_flight(self, *, timeout_seconds: float = 10.0) -> bool:
        """Block until all in-flight reconciliations drain or timeout elapses."""
        with self._drain_cond:
            return self._drain_cond.wait_for(
                lambda: self.in_flight_reconciles == 0,
                timeout=max(0.0, timeout_seconds),
            )

    def mark_shutting_down(self) -> None:
        """Mark the operator as gracefully shutting down (not ready for new work)."""
        with self._lock:
            self.shutting_down = True
            self.ready = False

    def record_reconcile_success(self) -> None:
        """Record a completed reconciliation pass."""
        now = datetime.now(UTC)
        with self._lock:
            self.reconcile_count += 1
            self.last_reconcile_at = now
            self.last_error = None

    def record_reconcile_error(self, message: str) -> None:
        """Record the latest reconciliation error message."""
        with self._lock:
            self.last_error = message

    def liveness_status(self) -> dict[str, Any]:
        """Return liveness probe payload."""
        with self._lock:
            return {
                "alive": not self.shutting_down,
                "started": self.started,
                "shuttingDown": self.shutting_down,
                "startedAt": self.started_at.isoformat() if self.started_at else None,
            }

    def readiness_status(self) -> dict[str, Any]:
        """Return readiness probe payload."""
        with self._lock:
            return {
                "ready": self.started and self.ready and not self.shutting_down,
                "started": self.started,
                "shuttingDown": self.shutting_down,
                "recoveryCompleted": self.recovery_completed,
                "leader": self.leader,
                "coordinationMode": self.coordination_mode,
                "inFlightReconciles": self.in_flight_reconciles,
                "runningWorkflows": self.running_workflows,
                "queuedWorkflows": self.queued_workflows,
                "reconcileCount": self.reconcile_count,
                "lastReconcileAt": (
                    self.last_reconcile_at.isoformat() if self.last_reconcile_at else None
                ),
                "lastRecoveryAt": (
                    self.last_recovery_at.isoformat() if self.last_recovery_at else None
                ),
                "lastError": self.last_error,
            }


__all__ = ["OperatorHealthState"]
