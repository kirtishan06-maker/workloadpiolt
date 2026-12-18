"""Operator liveness and readiness probe state tracking."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from threading import Lock
from typing import Any


@dataclass(slots=True)
class OperatorHealthState:
    """Thread-safe health and readiness state for the Kopf operator."""

    started: bool = False
    ready: bool = False
    shutting_down: bool = False
    started_at: datetime | None = None
    last_reconcile_at: datetime | None = None
    last_error: str | None = None
    reconcile_count: int = 0
    _lock: Lock = field(default_factory=Lock, repr=False)

    def mark_started(self, *, ready: bool = True) -> None:
        """Record operator startup completion."""
        now = datetime.now(UTC)
        with self._lock:
            self.started = True
            self.ready = ready
            self.shutting_down = False
            self.started_at = now
            self.last_error = None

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
                "reconcileCount": self.reconcile_count,
                "lastReconcileAt": (
                    self.last_reconcile_at.isoformat() if self.last_reconcile_at else None
                ),
                "lastError": self.last_error,
            }


__all__ = ["OperatorHealthState"]
