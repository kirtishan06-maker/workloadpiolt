"""Tests for the official Kubernetes API adapter."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException
from kubernetes.config.config_exception import ConfigException

from workloadpilot.domain import (
    BatchWorkflow,
    WorkflowMetadata,
    WorkflowSpec,
    WorkflowStage,
)
from workloadpilot.kubernetes.client import (
    KubernetesAdapterError,
    KubernetesClientPort,
    KubernetesConflictError,
    KubernetesNotFoundError,
    KubernetesPermissionError,
    KubernetesTransientError,
    KubernetesValidationError,
    OfficialKubernetesAdapter,
    _translate_api_exception,
    is_retryable_k8s_error,
    load_kubernetes_api_client,
)
from workloadpilot.kubernetes.job_builder import build_stage_job


def make_job() -> client.V1Job:
    workflow = BatchWorkflow(
        metadata=WorkflowMetadata(
            name="demo-workflow",
            namespace="default",
            uid="workflow-uid",
        ),
        spec=WorkflowSpec(
            stages=[
                WorkflowStage(
                    name="prepare",
                    image="python:3.12-slim",
                    command=["python"],
                    args=["run.py"],
                )
            ]
        ),
    )
    return build_stage_job(workflow, workflow.spec.stages[0])


def make_adapter() -> tuple[OfficialKubernetesAdapter, MagicMock, MagicMock, MagicMock]:
    batch = MagicMock()
    custom = MagicMock()
    core = MagicMock()
    adapter = OfficialKubernetesAdapter(
        batch_v1=batch,
        custom_objects=custom,
        core_v1=core,
    )
    return adapter, batch, custom, core


@pytest.mark.parametrize(
    ("status", "expected", "retryable"),
    [
        (404, KubernetesNotFoundError, False),
        (409, KubernetesConflictError, True),
        (401, KubernetesPermissionError, False),
        (403, KubernetesPermissionError, False),
        (400, KubernetesValidationError, False),
        (422, KubernetesValidationError, False),
        (408, KubernetesTransientError, True),
        (429, KubernetesTransientError, True),
        (500, KubernetesTransientError, True),
        (502, KubernetesTransientError, True),
        (503, KubernetesTransientError, True),
        (504, KubernetesTransientError, True),
        (418, KubernetesAdapterError, False),
    ],
)
def test_api_exception_translation(
    status: int,
    expected: type[KubernetesAdapterError],
    retryable: bool,
) -> None:
    error = ApiException(status=status, reason="Bearer secret-token failure")
    translated = _translate_api_exception(error, operation="test")

    assert isinstance(translated, expected)
    assert isinstance(translated, KubernetesAdapterError)
    assert translated.status_code == status
    assert translated.retryable is retryable
    assert is_retryable_k8s_error(translated) is retryable
    assert "secret-token" not in str(translated)
    assert "[REDACTED]" in str(translated)


def test_create_job_calls_batch_api() -> None:
    adapter, batch, _, _ = make_adapter()
    job = make_job()
    batch.create_namespaced_job.return_value = job

    result = adapter.create_job("default", job)

    assert result is job
    batch.create_namespaced_job.assert_called_once_with(
        namespace="default",
        body=job,
    )


def test_create_job_rejects_namespace_mismatch() -> None:
    adapter, batch, _, _ = make_adapter()
    job = make_job()
    assert job.metadata is not None
    job.metadata.namespace = "other"

    with pytest.raises(KubernetesValidationError):
        adapter.create_job("default", job)

    batch.create_namespaced_job.assert_not_called()


def test_create_job_translates_api_error() -> None:
    adapter, batch, _, _ = make_adapter()
    batch.create_namespaced_job.side_effect = ApiException(
        status=409,
        reason="AlreadyExists",
    )

    with pytest.raises(KubernetesConflictError):
        adapter.create_job("default", make_job())


def test_get_job_returns_job() -> None:
    adapter, batch, _, _ = make_adapter()
    job = make_job()
    batch.read_namespaced_job.return_value = job

    assert adapter.get_job("default", "demo-job") is job
    batch.read_namespaced_job.assert_called_once_with(
        name="demo-job",
        namespace="default",
    )


def test_get_job_returns_none_on_404() -> None:
    adapter, batch, _, _ = make_adapter()
    batch.read_namespaced_job.side_effect = ApiException(status=404)

    assert adapter.get_job("default", "demo-job") is None


def test_get_job_translates_non_404_error() -> None:
    adapter, batch, _, _ = make_adapter()
    batch.read_namespaced_job.side_effect = ApiException(status=403)

    with pytest.raises(KubernetesPermissionError):
        adapter.get_job("default", "demo-job")


def test_list_workflow_jobs_uses_workflow_label() -> None:
    adapter, batch, _, _ = make_adapter()
    expected = [make_job()]
    batch.list_namespaced_job.return_value = client.V1JobList(items=expected)

    result = adapter.list_workflow_jobs("default", "demo-workflow")

    assert result == expected
    batch.list_namespaced_job.assert_called_once_with(
        namespace="default",
        label_selector="workflows.workloadpilot.dev/workflow=demo-workflow",
    )


def test_list_workflow_jobs_with_stage_filter() -> None:
    adapter, batch, _, _ = make_adapter()
    expected = [make_job()]
    batch.list_namespaced_job.return_value = client.V1JobList(items=expected)

    result = adapter.list_workflow_jobs("default", "demo-workflow", stage_name="prepare")

    assert result == expected
    batch.list_namespaced_job.assert_called_once_with(
        namespace="default",
        label_selector=(
            "workflows.workloadpilot.dev/workflow=demo-workflow,"
            "workflows.workloadpilot.dev/stage=prepare"
        ),
    )


def test_list_workflow_jobs_handles_empty_items() -> None:
    adapter, batch, _, _ = make_adapter()
    batch.list_namespaced_job.return_value = client.V1JobList(items=[])

    assert adapter.list_workflow_jobs("default", "demo-workflow") == []

    batch.list_namespaced_job.return_value = SimpleNamespace(items=None)
    assert adapter.list_workflow_jobs("default", "demo-workflow") == []


def test_list_workflow_jobs_translates_api_error() -> None:
    adapter, batch, _, _ = make_adapter()
    batch.list_namespaced_job.side_effect = ApiException(status=503, reason="Service Unavailable")

    with pytest.raises(KubernetesTransientError) as exc_info:
        adapter.list_workflow_jobs("default", "demo-workflow")
    assert exc_info.value.retryable is True


def test_delete_job_returns_true_when_deleted() -> None:
    adapter, batch, _, _ = make_adapter()

    assert adapter.delete_job("default", "demo-job") is True
    batch.delete_namespaced_job.assert_called_once_with(
        name="demo-job",
        namespace="default",
        propagation_policy="Background",
    )


def test_delete_job_returns_false_on_404() -> None:
    adapter, batch, _, _ = make_adapter()
    batch.delete_namespaced_job.side_effect = ApiException(status=404)

    assert adapter.delete_job("default", "demo-job") is False


def test_delete_job_translates_permission_error() -> None:
    adapter, batch, _, _ = make_adapter()
    batch.delete_namespaced_job.side_effect = ApiException(status=403)

    with pytest.raises(KubernetesPermissionError):
        adapter.delete_job("default", "demo-job")


def test_get_workflow_returns_mapping() -> None:
    adapter, _, custom, _ = make_adapter()
    expected = {"metadata": {"name": "demo-workflow"}}
    custom.get_namespaced_custom_object.return_value = expected

    assert adapter.get_workflow("default", "demo-workflow") == expected
    custom.get_namespaced_custom_object.assert_called_once()


def test_get_workflow_returns_none_on_404() -> None:
    adapter, _, custom, _ = make_adapter()
    custom.get_namespaced_custom_object.side_effect = ApiException(status=404)

    assert adapter.get_workflow("default", "demo-workflow") is None


def test_get_workflow_rejects_non_mapping_response() -> None:
    adapter, _, custom, _ = make_adapter()
    custom.get_namespaced_custom_object.return_value = ["unexpected"]

    with pytest.raises(KubernetesAdapterError):
        adapter.get_workflow("default", "demo-workflow")


def test_list_workflows_uses_namespace_api() -> None:
    adapter, _, custom, _ = make_adapter()
    expected = [{"metadata": {"name": "one"}}]
    custom.list_namespaced_custom_object.return_value = {"items": expected}

    assert adapter.list_workflows("default") == expected
    custom.list_namespaced_custom_object.assert_called_once()


def test_list_workflows_uses_cluster_api_without_namespace() -> None:
    adapter, _, custom, _ = make_adapter()
    custom.list_cluster_custom_object.return_value = {"items": [{"metadata": {"name": "one"}}]}

    result = adapter.list_workflows()

    assert len(result) == 1
    custom.list_cluster_custom_object.assert_called_once()


def test_list_workflows_filters_invalid_items() -> None:
    adapter, _, custom, _ = make_adapter()
    custom.list_cluster_custom_object.return_value = {
        "items": [{"metadata": {"name": "one"}}, "invalid", None]
    }

    assert adapter.list_workflows() == [{"metadata": {"name": "one"}}]


def test_list_workflows_handles_invalid_response() -> None:
    adapter, _, custom, _ = make_adapter()
    custom.list_cluster_custom_object.return_value = None

    assert adapter.list_workflows() == []


def test_patch_workflow_status_wraps_status_payload() -> None:
    adapter, _, custom, _ = make_adapter()
    expected = {"status": {"phase": "Running"}}
    custom.patch_namespaced_custom_object_status.return_value = expected

    result = adapter.patch_workflow_status(
        "default",
        "demo-workflow",
        {"phase": "Running"},
    )

    assert result == expected
    call = custom.patch_namespaced_custom_object_status.call_args
    assert call.kwargs["body"] == {"status": {"phase": "Running"}}


def test_patch_workflow_status_preserves_existing_wrapper() -> None:
    adapter, _, custom, _ = make_adapter()
    custom.patch_namespaced_custom_object_status.return_value = {"status": {"phase": "Running"}}

    adapter.patch_workflow_status(
        "default",
        "demo-workflow",
        {"status": {"phase": "Running"}},
    )

    call = custom.patch_namespaced_custom_object_status.call_args
    assert call.kwargs["body"] == {"status": {"phase": "Running"}}


def test_patch_workflow_status_rejects_non_mapping_response() -> None:
    adapter, _, custom, _ = make_adapter()
    custom.patch_namespaced_custom_object_status.return_value = []

    with pytest.raises(KubernetesAdapterError):
        adapter.patch_workflow_status(
            "default",
            "demo-workflow",
            {"phase": "Running"},
        )


def test_list_job_pods_returns_pods() -> None:
    adapter, _, _, core = make_adapter()
    expected = [client.V1Pod(metadata=client.V1ObjectMeta(name="pod-one"))]
    core.list_namespaced_pod.return_value = client.V1PodList(items=expected)

    result = adapter.list_job_pods("default", "demo-job")

    assert result == expected
    core.list_namespaced_pod.assert_called_once_with(
        namespace="default",
        label_selector="batch.kubernetes.io/job-name=demo-job",
    )


def test_list_job_pods_handles_empty_items() -> None:
    adapter, _, _, core = make_adapter()
    core.list_namespaced_pod.return_value = client.V1PodList(items=[])

    assert adapter.list_job_pods("default", "demo-job") == []


def test_list_job_pods_translates_api_error() -> None:
    adapter, _, _, core = make_adapter()
    core.list_namespaced_pod.side_effect = ApiException(status=403)

    with pytest.raises(KubernetesPermissionError):
        adapter.list_job_pods("default", "demo-job")


def test_delete_job_rejects_invalid_propagation_policy() -> None:
    adapter, batch, _, _ = make_adapter()

    with pytest.raises(KubernetesValidationError, match="propagation_policy"):
        adapter.delete_job("default", "demo-job", propagation_policy="Invalid")

    batch.delete_namespaced_job.assert_not_called()


def test_adapter_implements_kubernetes_client_port() -> None:
    adapter, _, _, _ = make_adapter()
    assert isinstance(adapter, KubernetesClientPort)


def test_load_kubernetes_api_client_modes_and_errors() -> None:
    with (
        patch("workloadpilot.kubernetes.client.config.load_incluster_config") as mock_in,
        patch("workloadpilot.kubernetes.client.client.ApiClient") as mock_api,
    ):
        load_kubernetes_api_client(in_cluster=True)
        mock_in.assert_called_once_with()
        mock_api.assert_called_once_with()

    with (
        patch("workloadpilot.kubernetes.client.config.load_kube_config") as mock_kube,
        patch("workloadpilot.kubernetes.client.client.ApiClient") as mock_api,
    ):
        load_kubernetes_api_client(in_cluster=False, kubeconfig_path="  /tmp/kube.yaml  ")
        mock_kube.assert_called_once_with(config_file="/tmp/kube.yaml")
        mock_api.assert_called_once_with()

    with pytest.raises(KubernetesAdapterError, match="kubeconfig_path must not be empty"):
        load_kubernetes_api_client(kubeconfig_path="   ")

    with (
        patch(
            "workloadpilot.kubernetes.client.config.load_kube_config",
            side_effect=ConfigException("Invalid kube-config Bearer secret123"),
        ),
        pytest.raises(KubernetesAdapterError) as exc_info,
    ):
        load_kubernetes_api_client()
    assert exc_info.value.code == "KUBERNETES_CONFIG_ERROR"
    assert "secret123" not in str(exc_info.value)


def test_workflow_methods_translate_api_errors() -> None:
    adapter, _, custom, _ = make_adapter()
    custom.get_namespaced_custom_object.side_effect = ApiException(status=500, reason="Boom")
    custom.list_namespaced_custom_object.side_effect = ApiException(status=429, reason="TooMany")
    custom.patch_namespaced_custom_object_status.side_effect = ApiException(
        status=409, reason="Conflict"
    )

    with pytest.raises(KubernetesTransientError):
        adapter.get_workflow("default", "demo-workflow")
    with pytest.raises(KubernetesTransientError):
        adapter.list_workflows("default")
    with pytest.raises(KubernetesConflictError) as conflict_exc:
        adapter.patch_workflow_status("default", "demo-workflow", {"phase": "Running"})
    assert conflict_exc.value.retryable is True
