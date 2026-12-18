"""Official Kubernetes Python client adapter and abstract port."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Protocol, cast, runtime_checkable

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from kubernetes.config.config_exception import ConfigException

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
    ) -> None:
        super().__init__(sanitize_message(message))
        self.status_code = status_code
        self.code = code
        self.retryable = retryable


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

    def __init__(self, message: str, *, status_code: int) -> None:
        super().__init__(
            message,
            status_code=status_code,
            code="KUBERNETES_TRANSIENT_ERROR",
            retryable=True,
        )


def is_retryable_k8s_error(error: BaseException) -> bool:
    """Return True if an exception represents a retryable Kubernetes adapter error."""
    return isinstance(error, KubernetesAdapterError) and error.retryable


def _translate_api_exception(exc: ApiException, *, operation: str) -> KubernetesAdapterError:
    """Map an ApiException into a typed, sanitized KubernetesAdapterError."""
    status_code = getattr(exc, "status", None)
    reason = getattr(exc, "reason", None) or "UnknownError"
    detail = f"{operation} failed (status={status_code}, reason={reason})"

    if status_code == 404:
        return KubernetesNotFoundError(detail)
    if status_code == 409:
        return KubernetesConflictError(detail)
    if status_code in (401, 403):
        return KubernetesPermissionError(detail, status_code=int(status_code))
    if status_code in (400, 422):
        return KubernetesValidationError(detail, status_code=int(status_code))
    if isinstance(status_code, int) and status_code in RETRYABLE_STATUS_CODES:
        return KubernetesTransientError(detail, status_code=status_code)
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

    def create_job(self, namespace: str, job: client.V1Job) -> client.V1Job:
        """Create a validated Kubernetes Job in `namespace`."""
        ns = validate_dns_label(namespace, field_name="namespace")
        validate_job_spec(job)
        if job.metadata is not None and job.metadata.namespace != ns:
            raise KubernetesValidationError(
                f"job namespace '{job.metadata.namespace}' does not match target '{ns}'"
            )
        try:
            created: client.V1Job = self._batch_v1.create_namespaced_job(namespace=ns, body=job)
            return created
        except ApiException as exc:
            raise _translate_api_exception(exc, operation=f"create_job({ns})") from exc

    def get_job(self, namespace: str, name: str) -> client.V1Job | None:
        """Fetch a Kubernetes Job by name, returning None on 404."""
        ns = validate_dns_label(namespace, field_name="namespace")
        job_name = validate_dns_subdomain(name, field_name="job_name")
        try:
            job: client.V1Job = self._batch_v1.read_namespaced_job(name=job_name, namespace=ns)
            return job
        except ApiException as exc:
            if getattr(exc, "status", None) == 404:
                return None
            raise _translate_api_exception(exc, operation=f"get_job({ns}/{job_name})") from exc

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
        try:
            job_list: client.V1JobList = self._batch_v1.list_namespaced_job(
                namespace=ns,
                label_selector=label_selector,
            )
            return list(job_list.items or [])
        except ApiException as exc:
            raise _translate_api_exception(
                exc, operation=f"list_workflow_jobs({ns}/{wf_name})"
            ) from exc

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
            raise _translate_api_exception(exc, operation=f"delete_job({ns}/{job_name})") from exc

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None:
        """Fetch a BatchWorkflow custom resource dict, returning None on 404."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="workflow_name")
        try:
            obj = self._custom_objects.get_namespaced_custom_object(
                group=API_GROUP,
                version=API_VERSION,
                namespace=ns,
                plural=WORKFLOW_PLURAL,
                name=wf_name,
            )
            if not isinstance(obj, Mapping):
                raise KubernetesAdapterError("unexpected non-mapping custom object response")
            return {str(k): v for k, v in obj.items()}
        except ApiException as exc:
            if getattr(exc, "status", None) == 404:
                return None
            raise _translate_api_exception(exc, operation=f"get_workflow({ns}/{wf_name})") from exc

    def list_workflows(self, namespace: str | None = None) -> list[dict[str, Any]]:
        """List BatchWorkflow custom resources across one or all namespaces."""
        try:
            if namespace is not None:
                ns = validate_dns_label(namespace, field_name="namespace")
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
        except ApiException as exc:
            raise _translate_api_exception(exc, operation="list_workflows") from exc

    def patch_workflow_status(
        self,
        namespace: str,
        name: str,
        status_payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Patch the BatchWorkflow `.status` subresource."""
        ns = validate_dns_label(namespace, field_name="namespace")
        wf_name = validate_dns_subdomain(name, field_name="workflow_name")
        body = (
            dict(status_payload) if "status" in status_payload else {"status": dict(status_payload)}
        )
        try:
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
        except ApiException as exc:
            raise _translate_api_exception(
                exc, operation=f"patch_workflow_status({ns}/{wf_name})"
            ) from exc

    def list_job_pods(self, namespace: str, job_name: str) -> list[client.V1Pod]:
        """List Pods belonging to a given Kubernetes Job."""
        ns = validate_dns_label(namespace, field_name="namespace")
        j_name = validate_dns_subdomain(job_name, field_name="job_name")
        try:
            pod_list: client.V1PodList = self._core_v1.list_namespaced_pod(
                namespace=ns,
                label_selector=f"batch.kubernetes.io/job-name={j_name}",
            )
            return list(pod_list.items or [])
        except ApiException as exc:
            raise _translate_api_exception(exc, operation=f"list_job_pods({ns}/{j_name})") from exc


__all__ = [
    "RETRYABLE_STATUS_CODES",
    "VALID_PROPAGATION_POLICIES",
    "WORKFLOW_PLURAL",
    "KubernetesAdapterError",
    "KubernetesClientPort",
    "KubernetesConflictError",
    "KubernetesNotFoundError",
    "KubernetesPermissionError",
    "KubernetesTransientError",
    "KubernetesValidationError",
    "OfficialKubernetesAdapter",
    "is_retryable_k8s_error",
    "load_kubernetes_api_client",
]
