"""Official Kubernetes Python client adapter and abstract port."""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, Protocol, cast, runtime_checkable

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from kubernetes.config.config_exception import ConfigException
from urllib3.exceptions import HTTPError as Urllib3HTTPError
from urllib3.exceptions import MaxRetryError, NewConnectionError, ReadTimeoutError

from workloadpilot.domain import (
    API_GROUP,
    API_VERSION,
    validate_dns_label,
    validate_dns_subdomain,
)
from workloadpilot.kubernetes.job_builder import (
    LABEL_STAGE,
    LABEL_WORKFLOW,
    validate_job_spec,
)
from workloadpilot.observability.logging import sanitize_message

WORKFLOW_PLURAL = "batchworkflows"
RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({408, 409, 429, 500, 502, 503, 504})
TRANSIENT_HTTP_RETRY_CODES: frozenset[int] = frozenset({408, 429, 500, 502, 503, 504})
VALID_PROPAGATION_POLICIES: frozenset[str] = frozenset({"Orphan", "Background", "Foreground"})


class KubernetesAdapterError(RuntimeError):
    """Base error raised by Kubernetes adapter operations."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str = "KUBERNETES_API_ERROR",
        retryable: bool = False,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(sanitize_message(message))
        self.status_code = status_code
        self.code = code
        self.retryable = retryable
        self.retry_after_seconds = retry_after_seconds


class KubernetesNotFoundError(KubernetesAdapterError):
    """Raised when a required Kubernetes resource does not exist (HTTP 404)."""

    def __init__(self, message: str) -> None:
        super().__init__(
            message,
            status_code=404,
            code="KUBERNETES_NOT_FOUND",
            retryable=False,
        )


class KubernetesConflictError(KubernetesAdapterError):
    """Raised on resource version or already-exists conflict (HTTP 409)."""

    def __init__(self, message: str) -> None:
        super().__init__(
            message,
            status_code=409,
            code="KUBERNETES_CONFLICT",
            retryable=True,
        )


class KubernetesPermissionError(KubernetesAdapterError):
    """Raised on unauthorized or forbidden API responses (HTTP 401/403)."""

    def __init__(self, message: str, *, status_code: int = 403) -> None:
        super().__init__(
            message,
            status_code=status_code,
            code="KUBERNETES_PERMISSION_DENIED",
            retryable=False,
        )


class KubernetesValidationError(KubernetesAdapterError):
    """Raised when the Kubernetes API server rejects an object (HTTP 400/422)."""

    def __init__(self, message: str, *, status_code: int = 422) -> None:
        super().__init__(
            message,
            status_code=status_code,
            code="KUBERNETES_VALIDATION_FAILED",
            retryable=False,
        )


class KubernetesTransientError(KubernetesAdapterError):
    """Raised on transient/rate-limited Kubernetes API errors (408, 429, 5xx)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int,
        code: str = "KUBERNETES_TRANSIENT_ERROR",
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(
            message,
            status_code=status_code,
            code=code,
            retryable=True,
            retry_after_seconds=retry_after_seconds,
        )


class KubernetesRateLimitError(KubernetesTransientError):
    """Raised when the Kubernetes API server rate-limits a request (HTTP 429)."""

    def __init__(
        self,
        message: str,
        *,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(
            message,
            status_code=429,
            code="KUBERNETES_RATE_LIMITED",
            retry_after_seconds=retry_after_seconds,
        )


class KubernetesTimeoutError(KubernetesTransientError):
    """Raised when a Kubernetes API request times out (HTTP 408 or socket timeout)."""

    def __init__(self, message: str, *, status_code: int = 408) -> None:
        super().__init__(
            message,
            status_code=status_code,
            code="KUBERNETES_TIMEOUT",
        )


class KubernetesConnectionError(KubernetesTransientError):
    """Raised when connecting to the Kubernetes API server fails."""

    def __init__(self, message: str) -> None:
        super().__init__(
            message,
            status_code=503,
            code="KUBERNETES_CONNECTION_ERROR",
        )


@dataclass(frozen=True, slots=True)
class RetryConfig:
    """Bounded exponential backoff settings for transient Kubernetes API errors."""

    max_attempts: int = 3
    base_delay_seconds: float = 0.25
    max_delay_seconds: float = 30.0
    backoff_factor: float = 2.0
    jitter_ratio: float = 0.2

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.base_delay_seconds < 0:
            raise ValueError("base_delay_seconds must be >= 0")
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError("max_delay_seconds must be >= base_delay_seconds")
        if self.backoff_factor < 1.0:
            raise ValueError("backoff_factor must be >= 1.0")
        if not 0.0 <= self.jitter_ratio <= 1.0:
            raise ValueError("jitter_ratio must be between 0.0 and 1.0")


def parse_retry_after_header(
    headers: Mapping[str, Any] | None,
    *,
    now: datetime | None = None,
) -> float | None:
    """Parse HTTP Retry-After header (seconds or HTTP-date) into non-negative seconds."""
    if not headers:
        return None
    raw_value: Any = None
    for key, val in headers.items():
        if str(key).lower() == "retry-after":
            raw_value = val
            break
    if raw_value is None:
        return None
    text = str(raw_value).strip()
    if not text:
        return None
    try:
        seconds = float(text)
        return max(0.0, seconds) if seconds >= 0.0 else None
    except ValueError:
        pass
    try:
        parsed_dt = parsedate_to_datetime(text)
        if parsed_dt.tzinfo is None:
            parsed_dt = parsed_dt.replace(tzinfo=UTC)
        ref = now if now is not None else datetime.now(UTC)
        return max(0.0, (parsed_dt - ref).total_seconds())
    except (TypeError, ValueError):
        return None


def compute_api_retry_delay(
    attempt: int,
    config: RetryConfig,
    *,
    retry_after_seconds: float | None = None,
    rng: Callable[[], float] = random.random,
) -> float:
    """Compute bounded retry delay with optional Retry-After floor and jitter."""
    exponent = max(0, attempt - 1)
    raw_delay = config.base_delay_seconds * (config.backoff_factor**exponent)
    bounded = min(raw_delay, config.max_delay_seconds)
    if config.jitter_ratio > 0.0 and bounded > 0.0:
        jitter_span = bounded * config.jitter_ratio
        sample = max(0.0, min(1.0, rng()))
        bounded = max(0.0, bounded + (sample * 2.0 - 1.0) * jitter_span)
    if retry_after_seconds is not None and retry_after_seconds >= 0.0:
        bounded = max(bounded, retry_after_seconds)
    return min(bounded, config.max_delay_seconds)


def execute_with_retry[T](
    operation_name: str,
    fn: Callable[[], T],
    *,
    retry_config: RetryConfig | None = None,
    retry_conflicts: bool = False,
    sleep: Callable[[float], None] = time.sleep,
    rng: Callable[[], float] = random.random,
    on_retry: Callable[[str, str, int, float], None] | None = None,
) -> T:
    """Execute a Kubernetes API call with bounded retry for transient failures."""
    cfg = retry_config if retry_config is not None else RetryConfig(max_attempts=1)
    attempt = 0
    while True:
        attempt += 1
        try:
            return fn()
        except KubernetesAdapterError as exc:
            is_conflict = isinstance(exc, KubernetesConflictError)
            should_retry = (is_conflict and retry_conflicts) or (not is_conflict and exc.retryable)
            if not should_retry or attempt >= cfg.max_attempts:
                raise
            delay = compute_api_retry_delay(
                attempt,
                cfg,
                retry_after_seconds=exc.retry_after_seconds,
                rng=rng,
            )
            if on_retry is not None:
                on_retry(operation_name, exc.code, attempt, delay)
            if delay > 0.0:
                sleep(delay)


def _translate_network_exception(
    exc: BaseException,
    *,
    operation: str,
) -> KubernetesAdapterError:
    """Map timeout and connection errors into typed retryable adapter errors."""
    if isinstance(exc, (TimeoutError, ReadTimeoutError)):
        return KubernetesTimeoutError(f"{operation} timed out: {exc}")
    if isinstance(
        exc,
        (ConnectionError, NewConnectionError, MaxRetryError, Urllib3HTTPError),
    ):
        return KubernetesConnectionError(f"{operation} connection failed: {exc}")
    return KubernetesAdapterError(f"{operation} failed: {exc}", retryable=False)


def is_retryable_k8s_error(error: BaseException) -> bool:
    """Return True if an exception represents a retryable Kubernetes adapter error."""
    return isinstance(error, KubernetesAdapterError) and error.retryable


def _translate_api_exception(
    exc: ApiException,
    *,
    operation: str,
) -> KubernetesAdapterError:
    """Map an ApiException into a typed, sanitized KubernetesAdapterError."""
    status_code = getattr(exc, "status", None)
    reason = getattr(exc, "reason", None) or "UnknownError"
    headers = getattr(exc, "headers", None)
    retry_after = parse_retry_after_header(headers) if isinstance(headers, Mapping) else None
    detail = f"{operation} failed (status={status_code}, reason={reason})"

    if status_code == 404:
        return KubernetesNotFoundError(detail)
    if status_code == 409:
        return KubernetesConflictError(detail)
    if status_code in (401, 403):
        return KubernetesPermissionError(detail, status_code=int(status_code))
    if status_code in (400, 422):
        return KubernetesValidationError(detail, status_code=int(status_code))
    if status_code == 429:
        return KubernetesRateLimitError(detail, retry_after_seconds=retry_after)
    if status_code == 408:
        return KubernetesTimeoutError(detail, status_code=408)
    if isinstance(status_code, int) and status_code in RETRYABLE_STATUS_CODES:
        return KubernetesTransientError(
            detail,
            status_code=status_code,
            retry_after_seconds=retry_after,
        )
    return KubernetesAdapterError(detail, status_code=status_code, retryable=False)


@runtime_checkable
class KubernetesClientPort(Protocol):
    """Abstract adapter interface isolating domain/operator logic from Kubernetes SDK."""

    def create_job(self, namespace: str, job: client.V1Job) -> client.V1Job: ...

    def get_job(self, namespace: str, name: str) -> client.V1Job | None: ...

    def list_workflow_jobs(
        self,
        namespace: str,
        workflow_name: str,
        *,
        stage_name: str | None = None,
    ) -> list[client.V1Job]: ...

    def delete_job(
        self,
        namespace: str,
        name: str,
        *,
        propagation_policy: str = "Background",
    ) -> bool: ...

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None: ...

    def list_workflows(self, namespace: str | None = None) -> list[dict[str, Any]]: ...

    def patch_workflow_status(
        self,
        namespace: str,
        name: str,
        status_payload: Mapping[str, Any],
    ) -> dict[str, Any]: ...

    def list_job_pods(self, namespace: str, job_name: str) -> list[client.V1Pod]: ...


@runtime_checkable
class WorkflowControlClientPort(KubernetesClientPort, Protocol):
    """Extended adapter interface supporting workflow CRUD, lifecycle patching, and events."""

    def create_workflow(
        self,
        namespace: str,
        workflow_body: Mapping[str, Any],
    ) -> dict[str, Any]: ...

    def delete_workflow(self, namespace: str, name: str) -> bool: ...

    def patch_workflow_spec(
        self,
        namespace: str,
        name: str,
        spec_patch: Mapping[str, Any],
    ) -> dict[str, Any]: ...

    def patch_workflow_annotations(
        self,
        namespace: str,
        name: str,
        annotations: Mapping[str, str],
    ) -> dict[str, Any]: ...

    def list_workflow_events(
        self,
        namespace: str,
        workflow_name: str,
    ) -> list[dict[str, Any]]: ...


def load_kubernetes_api_client(
    *,
    in_cluster: bool = False,
    kubeconfig_path: str | None = None,
) -> client.ApiClient:
    """Configure and return an official Kubernetes ApiClient."""
    if kubeconfig_path is not None and not kubeconfig_path.strip():
        raise KubernetesAdapterError(
            "kubeconfig_path must not be empty when specified",
            code="KUBERNETES_CONFIG_ERROR",
        )
    try:
        if in_cluster:
            load_incluster = cast(Callable[[], None], config.load_incluster_config)
            load_incluster()
        else:
            load_kube = cast(Callable[..., None], config.load_kube_config)
            load_kube(config_file=kubeconfig_path.strip() if kubeconfig_path else None)
    except ConfigException as exc:
        raise KubernetesAdapterError(
            f"failed to load Kubernetes configuration: {exc}",
            code="KUBERNETES_CONFIG_ERROR",
        ) from exc
    return client.ApiClient()


class OfficialKubernetesAdapter:
    """Production Kubernetes adapter backed by the official `kubernetes` Python client."""

    def __init__(
        self,
        *,
        api_client: client.ApiClient | None = None,
        batch_v1: client.BatchV1Api | None = None,
        custom_objects: client.CustomObjectsApi | None = None,
        core_v1: client.CoreV1Api | None = None,
        retry_config: RetryConfig | None = None,
        sleep: Callable[[float], None] = time.sleep,
        rng: Callable[[], float] = random.random,
        on_retry: Callable[[str, str, int, float], None] | None = None,
    ) -> None:
        resolved_client = api_client
        if resolved_client is None and (
            batch_v1 is None or custom_objects is None or core_v1 is None
        ):
            resolved_client = client.ApiClient()

        self._batch_v1 = batch_v1 if batch_v1 is not None else client.BatchV1Api(resolved_client)
        self._custom_objects = (
            custom_objects
            if custom_objects is not None
            else client.CustomObjectsApi(resolved_client)
        )
        self._core_v1 = core_v1 if core_v1 is not None else client.CoreV1Api(resolved_client)
        self._retry_config = retry_config if retry_config is not None else RetryConfig()
        self._sleep = sleep
        self._rng = rng
        self._on_retry = on_retry

    def _call[T](
        self,
        operation: str,
        fn: Callable[[], T],
        *,
        retry_conflicts: bool = False,
    ) -> T:
        def _wrapped() -> T:
            try:
                return fn()
            except ApiException as exc:
                raise _translate_api_exception(exc, operation=operation) from exc
            except (TimeoutError, ConnectionError, Urllib3HTTPError) as exc:
                raise _translate_network_exception(exc, operation=operation) from exc

        return execute_with_retry(
            operation,
            _wrapped,
            retry_config=self._retry_config,
            retry_conflicts=retry_conflicts,
            sleep=self._sleep,
            rng=self._rng,
            on_retry=self._on_retry,
        )

    def create_job(self, namespace: str, job: client.V1Job) -> client.V1Job:
        """Create a validated Kubernetes Job in `namespace`."""
        ns = validate_dns_label(namespace, field_name="namespace")
        validate_job_spec(job)
        if job.metadata is not None and job.metadata.namespace != ns:
            raise KubernetesValidationError(
                f"job namespace '{job.metadata.namespace}' does not match target '{ns}'"
            )

        def _op() -> client.V1Job:
            created: client.V1Job = self._batch_v1.create_namespaced_job(
                namespace=ns,
                body=job,
            )
            return created

        return self._call(f"create_job({ns})", _op, retry_conflicts=False)

    def get_job(self, namespace: str, name: str) -> client.V1Job | None:
        """Fetch a Kubernetes Job by name, returning None on 404."""
        ns = validate_dns_label(namespace, field_name="namespace")
        job_name = validate_dns_subdomain(name, field_name="job_name")

        def _op() -> client.V1Job | None:
            try:
                job: client.V1Job = self._batch_v1.read_namespaced_job(
                    name=job_name,
                    namespace=ns,
                )
                return job
            except ApiException as exc:
                if getattr(exc, "status", None) == 404:
                    return None
                raise

        return self._call(f"get_job({ns}/{job_name})", _op)

    def list_workflow_jobs(
        self,
        namespace: str,
        workflow_name: str,
        *,
        stage_name: str | None = None,
    ) -> list[client.V1Job]:
        """List Jobs belonging to a specific BatchWorkflow (optionally filtered by stage)."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(workflow_name, field_name="workflow_name")
        label_selector = f"{LABEL_WORKFLOW}={wf_name}"
        if stage_name is not None:
            st_name = validate_dns_label(stage_name, field_name="stage_name")
            label_selector = f"{label_selector},{LABEL_STAGE}={st_name}"

        def _op() -> list[client.V1Job]:
            job_list: client.V1JobList = self._batch_v1.list_namespaced_job(
                namespace=ns,
                label_selector=label_selector,
            )
            return list(job_list.items or [])

        return self._call(f"list_workflow_jobs({ns}/{wf_name})", _op)

    def delete_job(
        self,
        namespace: str,
        name: str,
        *,
        propagation_policy: str = "Background",
    ) -> bool:
        """Delete a Job by name; return True if deleted, False if already absent (404)."""
        ns = validate_dns_label(namespace, field_name="namespace")
        job_name = validate_dns_subdomain(name, field_name="job_name")
        if propagation_policy not in VALID_PROPAGATION_POLICIES:
            raise KubernetesValidationError(
                f"invalid propagation_policy '{propagation_policy}'; "
                f"expected one of {sorted(VALID_PROPAGATION_POLICIES)}"
            )

        def _op() -> bool:
            try:
                self._batch_v1.delete_namespaced_job(
                    name=job_name,
                    namespace=ns,
                    propagation_policy=propagation_policy,
                )
                return True
            except ApiException as exc:
                if getattr(exc, "status", None) == 404:
                    return False
                raise

        return self._call(f"delete_job({ns}/{job_name})", _op)

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None:
        """Fetch a BatchWorkflow custom resource dict, returning None on 404."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="workflow_name")

        def _op() -> dict[str, Any] | None:
            try:
                obj = self._custom_objects.get_namespaced_custom_object(
                    group=API_GROUP,
                    version=API_VERSION,
                    namespace=ns,
                    plural=WORKFLOW_PLURAL,
                    name=wf_name,
                )
            except ApiException as exc:
                if getattr(exc, "status", None) == 404:
                    return None
                raise
            if not isinstance(obj, Mapping):
                raise KubernetesAdapterError("unexpected non-mapping custom object response")
            return {str(k): v for k, v in obj.items()}

        return self._call(f"get_workflow({ns}/{wf_name})", _op)

    def list_workflows(self, namespace: str | None = None) -> list[dict[str, Any]]:
        """List BatchWorkflow custom resources across one or all namespaces."""
        ns = (
            validate_dns_label(namespace, field_name="namespace") if namespace is not None else None
        )

        def _op() -> list[dict[str, Any]]:
            if ns is not None:
                resp = self._custom_objects.list_namespaced_custom_object(
                    group=API_GROUP,
                    version=API_VERSION,
                    namespace=ns,
                    plural=WORKFLOW_PLURAL,
                )
            else:
                resp = self._custom_objects.list_cluster_custom_object(
                    group=API_GROUP,
                    version=API_VERSION,
                    plural=WORKFLOW_PLURAL,
                )
            if not isinstance(resp, Mapping):
                return []
            raw_items = resp.get("items", [])
            if not isinstance(raw_items, list):
                return []
            return [
                {str(k): v for k, v in item.items()}
                for item in raw_items
                if isinstance(item, Mapping)
            ]

        return self._call("list_workflows", _op)

    def patch_workflow_status(
        self,
        namespace: str,
        name: str,
        status_payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Patch the BatchWorkflow `.status` subresource without blindly retrying 409 conflicts."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="workflow_name")
        body = (
            dict(status_payload) if "status" in status_payload else {"status": dict(status_payload)}
        )

        def _op() -> dict[str, Any]:
            patched = self._custom_objects.patch_namespaced_custom_object_status(
                group=API_GROUP,
                version=API_VERSION,
                namespace=ns,
                plural=WORKFLOW_PLURAL,
                name=wf_name,
                body=body,
            )
            if not isinstance(patched, Mapping):
                raise KubernetesAdapterError("unexpected non-mapping patch response")
            return {str(k): v for k, v in patched.items()}

        return self._call(
            f"patch_workflow_status({ns}/{wf_name})",
            _op,
            retry_conflicts=False,
        )

    def list_job_pods(self, namespace: str, job_name: str) -> list[client.V1Pod]:
        """List Pods belonging to a given Kubernetes Job."""
        ns = validate_dns_label(namespace, field_name="namespace")
        j_name = validate_dns_subdomain(job_name, field_name="job_name")

        def _op() -> list[client.V1Pod]:
            pod_list: client.V1PodList = self._core_v1.list_namespaced_pod(
                namespace=ns,
                label_selector=f"batch.kubernetes.io/job-name={j_name}",
            )
            return list(pod_list.items or [])

        return self._call(f"list_job_pods({ns}/{j_name})", _op)

    def create_workflow(
        self,
        namespace: str,
        workflow_body: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Create a BatchWorkflow custom resource in `namespace`."""
        ns = validate_dns_label(namespace, field_name="namespace")
        body = {str(k): v for k, v in workflow_body.items()}

        def _op() -> dict[str, Any]:
            created = self._custom_objects.create_namespaced_custom_object(
                group=API_GROUP,
                version=API_VERSION,
                namespace=ns,
                plural=WORKFLOW_PLURAL,
                body=body,
            )
            if not isinstance(created, Mapping):
                raise KubernetesAdapterError("unexpected non-mapping create response")
            return {str(k): v for k, v in created.items()}

        return self._call(f"create_workflow({ns})", _op, retry_conflicts=False)

    def delete_workflow(self, namespace: str, name: str) -> bool:
        """Delete a BatchWorkflow custom resource; return False if already absent (404)."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="workflow_name")

        def _op() -> bool:
            try:
                self._custom_objects.delete_namespaced_custom_object(
                    group=API_GROUP,
                    version=API_VERSION,
                    namespace=ns,
                    plural=WORKFLOW_PLURAL,
                    name=wf_name,
                )
                return True
            except ApiException as exc:
                if getattr(exc, "status", None) == 404:
                    return False
                raise

        return self._call(f"delete_workflow({ns}/{wf_name})", _op)

    def patch_workflow_spec(
        self,
        namespace: str,
        name: str,
        spec_patch: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Merge-patch fields on a BatchWorkflow `.spec` (e.g. suspend/resume)."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="workflow_name")
        body = {"spec": dict(spec_patch)}

        def _op() -> dict[str, Any]:
            patched = self._custom_objects.patch_namespaced_custom_object(
                group=API_GROUP,
                version=API_VERSION,
                namespace=ns,
                plural=WORKFLOW_PLURAL,
                name=wf_name,
                body=body,
            )
            if not isinstance(patched, Mapping):
                raise KubernetesAdapterError("unexpected non-mapping spec patch response")
            return {str(k): v for k, v in patched.items()}

        return self._call(
            f"patch_workflow_spec({ns}/{wf_name})",
            _op,
            retry_conflicts=False,
        )

    def patch_workflow_annotations(
        self,
        namespace: str,
        name: str,
        annotations: Mapping[str, str],
    ) -> dict[str, Any]:
        """Merge-patch metadata annotations on a BatchWorkflow (e.g. approval gates)."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="workflow_name")
        body = {"metadata": {"annotations": {str(k): str(v) for k, v in annotations.items()}}}

        def _op() -> dict[str, Any]:
            patched = self._custom_objects.patch_namespaced_custom_object(
                group=API_GROUP,
                version=API_VERSION,
                namespace=ns,
                plural=WORKFLOW_PLURAL,
                name=wf_name,
                body=body,
            )
            if not isinstance(patched, Mapping):
                raise KubernetesAdapterError("unexpected non-mapping annotation patch response")
            return {str(k): v for k, v in patched.items()}

        return self._call(
            f"patch_workflow_annotations({ns}/{wf_name})",
            _op,
            retry_conflicts=False,
        )

    def list_workflow_events(
        self,
        namespace: str,
        workflow_name: str,
    ) -> list[dict[str, Any]]:
        """List Kubernetes Events associated with a BatchWorkflow resource."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(workflow_name, field_name="workflow_name")
        field_selector = f"involvedObject.kind=BatchWorkflow,involvedObject.name={wf_name}"

        def _op() -> list[dict[str, Any]]:
            event_list = self._core_v1.list_namespaced_event(
                namespace=ns,
                field_selector=field_selector,
            )
            items: list[dict[str, Any]] = []
            for ev in list(event_list.items or []):
                ts = (
                    ev.last_timestamp
                    or ev.event_time
                    or ev.first_timestamp
                    or (ev.metadata.creation_timestamp if ev.metadata else None)
                )
                items.append(
                    {
                        "type": str(ev.type or "Normal"),
                        "reason": str(ev.reason or "Unknown"),
                        "message": sanitize_message(str(ev.message or "")),
                        "count": int(ev.count or 1),
                        "timestamp": ts,
                        "source": (
                            str(
                                ev.reporting_component or (ev.source.component if ev.source else "")
                            )
                            or None
                        ),
                    }
                )
            return items

        return self._call(f"list_workflow_events({ns}/{wf_name})", _op)


__all__ = [
    "RETRYABLE_STATUS_CODES",
    "TRANSIENT_HTTP_RETRY_CODES",
    "VALID_PROPAGATION_POLICIES",
    "WORKFLOW_PLURAL",
    "KubernetesAdapterError",
    "KubernetesClientPort",
    "KubernetesConflictError",
    "KubernetesConnectionError",
    "KubernetesNotFoundError",
    "KubernetesPermissionError",
    "KubernetesRateLimitError",
    "KubernetesTimeoutError",
    "KubernetesTransientError",
    "KubernetesValidationError",
    "OfficialKubernetesAdapter",
    "RetryConfig",
    "WorkflowControlClientPort",
    "compute_api_retry_delay",
    "execute_with_retry",
    "is_retryable_k8s_error",
    "load_kubernetes_api_client",
    "parse_retry_after_header",
]
