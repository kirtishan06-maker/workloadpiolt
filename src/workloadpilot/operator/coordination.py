"""Cross-replica leader election using Kubernetes coordination.k8s.io/v1 Leases."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import Protocol, runtime_checkable

from kubernetes import client
from kubernetes.client.exceptions import ApiException

from workloadpilot.observability.logging import get_logger

logger = get_logger("operator.coordination")


def _utc_now() -> datetime:
    return datetime.now(UTC)


@runtime_checkable
class ReconcilerLeaseProtocol(Protocol):
    """Contract for active-reconciler leadership coordination."""

    @property
    def mode(self) -> str: ...

    def acquire(self) -> bool: ...

    def renew(self) -> bool: ...

    def release(self) -> None: ...

    def is_leader(self) -> bool: ...


class SingleActiveReconcilerGuard:
    """Explicit single-replica mode when Kubernetes Lease leader election is disabled.

    WARNING: Do not scale replicas > 1 with this guard; enable Kubernetes Lease
    coordination (`leader_election_enabled=True`) for multi-replica deployments.
    """

    def __init__(self, holder_id: str) -> None:
        self._holder_id = holder_id
        self._active = False
        self._lock = Lock()

    @property
    def mode(self) -> str:
        return "single-active-reconciler"

    @property
    def holder_id(self) -> str:
        return self._holder_id

    def acquire(self) -> bool:
        with self._lock:
            self._active = True
            return True

    def renew(self) -> bool:
        with self._lock:
            return self._active

    def release(self) -> None:
        with self._lock:
            self._active = False

    def is_leader(self) -> bool:
        with self._lock:
            return self._active


class KubernetesLeaseCoordinator:
    """Cross-replica leader election backed by `coordination.k8s.io/v1` Lease objects."""

    def __init__(
        self,
        *,
        lease_name: str,
        namespace: str,
        holder_id: str,
        coordination_api: client.CoordinationV1Api | None = None,
        api_client: client.ApiClient | None = None,
        lease_duration_seconds: int = 30,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        if not lease_name.strip():
            raise ValueError("lease_name must not be empty")
        if not namespace.strip():
            raise ValueError("namespace must not be empty")
        if not holder_id.strip():
            raise ValueError("holder_id must not be empty")
        if lease_duration_seconds < 5:
            raise ValueError("lease_duration_seconds must be >= 5")

        self._lease_name = lease_name.strip()
        self._namespace = namespace.strip()
        self._holder_id = holder_id.strip()
        self._lease_duration = lease_duration_seconds
        self._clock = clock
        self._api = (
            coordination_api
            if coordination_api is not None
            else client.CoordinationV1Api(api_client or client.ApiClient())
        )
        self._is_leader = False
        self._lock = Lock()

    @property
    def mode(self) -> str:
        return "kubernetes-lease"

    @property
    def holder_id(self) -> str:
        return self._holder_id

    @property
    def lease_name(self) -> str:
        return self._lease_name

    def _is_expired(self, lease: client.V1Lease, now_utc: datetime) -> bool:
        spec = lease.spec
        if spec is None or not spec.holder_identity:
            return True
        if spec.renew_time is None:
            return True
        renew_time = (
            spec.renew_time.replace(tzinfo=UTC)
            if spec.renew_time.tzinfo is None
            else spec.renew_time.astimezone(UTC)
        )
        duration = int(spec.lease_duration_seconds or self._lease_duration)
        return now_utc >= renew_time + timedelta(seconds=duration)

    def acquire(self) -> bool:
        """Attempt to acquire or take over an expired Kubernetes Lease."""
        now_utc = self._clock()
        with self._lock:
            try:
                existing: client.V1Lease = self._api.read_namespaced_lease(
                    name=self._lease_name,
                    namespace=self._namespace,
                )
            except ApiException as exc:
                if getattr(exc, "status", None) != 404:
                    logger.warning(
                        "Failed reading coordination Lease",
                        extra={"lease": self._lease_name, "status": getattr(exc, "status", None)},
                    )
                    self._is_leader = False
                    return False
                body = client.V1Lease(
                    metadata=client.V1ObjectMeta(
                        name=self._lease_name,
                        namespace=self._namespace,
                    ),
                    spec=client.V1LeaseSpec(
                        holder_identity=self._holder_id,
                        lease_duration_seconds=self._lease_duration,
                        acquire_time=now_utc,
                        renew_time=now_utc,
                        lease_transitions=0,
                    ),
                )
                try:
                    self._api.create_namespaced_lease(namespace=self._namespace, body=body)
                    self._is_leader = True
                    return True
                except ApiException as create_exc:
                    if getattr(create_exc, "status", None) == 409:
                        self._is_leader = False
                        return False
                    raise

            spec = existing.spec or client.V1LeaseSpec()
            if spec.holder_identity == self._holder_id:
                return self._update_lease(existing, now_utc=now_utc, increment_transitions=False)
            if self._is_expired(existing, now_utc):
                return self._update_lease(existing, now_utc=now_utc, increment_transitions=True)

            self._is_leader = False
            return False

    def _update_lease(
        self,
        existing: client.V1Lease,
        *,
        now_utc: datetime,
        increment_transitions: bool,
    ) -> bool:
        spec = existing.spec or client.V1LeaseSpec()
        transitions = int(spec.lease_transitions or 0) + (1 if increment_transitions else 0)
        acquire_time = (
            now_utc if increment_transitions or not spec.acquire_time else spec.acquire_time
        )
        updated = client.V1Lease(
            metadata=client.V1ObjectMeta(
                name=self._lease_name,
                namespace=self._namespace,
                resource_version=existing.metadata.resource_version if existing.metadata else None,
            ),
            spec=client.V1LeaseSpec(
                holder_identity=self._holder_id,
                lease_duration_seconds=self._lease_duration,
                acquire_time=acquire_time,
                renew_time=now_utc,
                lease_transitions=transitions,
            ),
        )
        try:
            self._api.replace_namespaced_lease(
                name=self._lease_name,
                namespace=self._namespace,
                body=updated,
            )
            self._is_leader = True
            return True
        except ApiException as exc:
            if getattr(exc, "status", None) == 409:
                self._is_leader = False
                return False
            raise

    def renew(self) -> bool:
        """Renew the held Lease using optimistic concurrency."""
        return self.acquire()

    def release(self) -> None:
        """Voluntarily vacate the Lease during graceful shutdown if still held by this replica."""
        now_utc = self._clock()
        with self._lock:
            if not self._is_leader:
                return
            try:
                existing: client.V1Lease = self._api.read_namespaced_lease(
                    name=self._lease_name,
                    namespace=self._namespace,
                )
            except ApiException:
                self._is_leader = False
                return

            if existing.spec and existing.spec.holder_identity == self._holder_id:
                vacated = client.V1Lease(
                    metadata=client.V1ObjectMeta(
                        name=self._lease_name,
                        namespace=self._namespace,
                        resource_version=(
                            existing.metadata.resource_version if existing.metadata else None
                        ),
                    ),
                    spec=client.V1LeaseSpec(
                        holder_identity="",
                        lease_duration_seconds=self._lease_duration,
                        renew_time=now_utc,
                        lease_transitions=int(existing.spec.lease_transitions or 0),
                    ),
                )
                try:
                    self._api.replace_namespaced_lease(
                        name=self._lease_name,
                        namespace=self._namespace,
                        body=vacated,
                    )
                except ApiException as exc:
                    if getattr(exc, "status", None) not in (404, 409):
                        logger.warning(
                            "Failed releasing coordination Lease cleanly",
                            extra={"lease": self._lease_name, "error": str(exc)},
                        )
            self._is_leader = False

    def is_leader(self) -> bool:
        with self._lock:
            return self._is_leader


__all__ = [
    "KubernetesLeaseCoordinator",
    "ReconcilerLeaseProtocol",
    "SingleActiveReconcilerGuard",
]
