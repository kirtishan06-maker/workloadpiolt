"""Unit tests for application and operator configuration."""

import pytest
from pydantic import ValidationError

from workloadpilot.config import (
    ApiSettings,
    Environment,
    LogFormat,
    LogLevel,
    ObservabilitySettings,
    WorkloadPilotSettings,
    clear_settings_cache,
    get_settings,
)
from workloadpilot.operator.settings import OperatorSettings


@pytest.mark.unit
def test_default_settings() -> None:
    settings = WorkloadPilotSettings()
    assert settings.app_name == "workloadpilot"
    assert settings.environment == Environment.DEVELOPMENT
    assert settings.in_cluster is False
    assert settings.kubeconfig_path is None
    assert settings.operator.namespace is None
    assert settings.operator.max_concurrent_workflows == 10
    assert settings.operator.max_concurrent_stages_per_workflow == 4
    assert settings.api.host == "127.0.0.1"
    assert settings.api.port == 8000
    assert settings.observability.log_level == LogLevel.INFO
    assert settings.observability.log_format == LogFormat.JSON


@pytest.mark.unit
def test_environment_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WORKLOADPILOT_ENVIRONMENT", "production")
    monkeypatch.setenv("WORKLOADPILOT_IN_CLUSTER", "true")
    monkeypatch.setenv("WORKLOADPILOT_OPERATOR_NAMESPACE", "  batch-ns  ")
    monkeypatch.setenv("WORKLOADPILOT_OPERATOR_MAX_CONCURRENT_WORKFLOWS", "25")
    monkeypatch.setenv("WORKLOADPILOT_API_PORT", "8080")
    monkeypatch.setenv("WORKLOADPILOT_OBS_LOG_LEVEL", "debug")
    monkeypatch.setenv("WORKLOADPILOT_OBS_LOG_FORMAT", "CONSOLE")

    clear_settings_cache()
    try:
        settings = get_settings()
        assert settings.environment == Environment.PRODUCTION
        assert settings.in_cluster is True
        assert settings.operator.namespace == "batch-ns"
        assert settings.operator.max_concurrent_workflows == 25
        assert settings.api.port == 8080
        assert settings.observability.log_level == LogLevel.DEBUG
        assert settings.observability.log_format == LogFormat.CONSOLE
    finally:
        clear_settings_cache()


@pytest.mark.unit
def test_nested_delimiter_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WORKLOADPILOT_OPERATOR__RECONCILE_INTERVAL_SECONDS", "15")
    monkeypatch.setenv("WORKLOADPILOT_API__PAGE_SIZE_DEFAULT", "50")

    settings = WorkloadPilotSettings()
    assert settings.operator.reconcile_interval_seconds == 15
    assert settings.api.page_size_default == 50


@pytest.mark.unit
@pytest.mark.parametrize(
    ("kwargs", "exc_match"),
    [
        ({"namespace": "   "}, "namespace must not be empty"),
        ({"max_concurrent_workflows": 0}, "greater than or equal to 1"),
        ({"max_concurrent_stages_per_workflow": 0}, "greater than or equal to 1"),
        ({"reconcile_interval_seconds": 0}, "greater than or equal to 1"),
    ],
)
def test_operator_settings_validation_rejects_invalid_values(
    kwargs: dict[str, object],
    exc_match: str,
) -> None:
    with pytest.raises(ValidationError, match=exc_match):
        OperatorSettings(**kwargs)  # type: ignore[arg-type]


@pytest.mark.unit
def test_api_settings_rejects_invalid_pagination_and_port() -> None:
    with pytest.raises(ValidationError, match="page_size_default must be <= page_size_max"):
        ApiSettings(page_size_default=150, page_size_max=100)

    with pytest.raises(ValidationError, match="less than or equal to 65535"):
        ApiSettings(port=70000)


@pytest.mark.unit
def test_observability_settings_rejects_unknown_log_level() -> None:
    with pytest.raises(ValidationError):
        ObservabilitySettings(log_level="TRACE")  # type: ignore[arg-type]


@pytest.mark.unit
def test_root_settings_rejects_blank_kubeconfig_path_and_strips_valid_path() -> None:
    with pytest.raises(ValidationError, match="kubeconfig_path must not be empty"):
        WorkloadPilotSettings(kubeconfig_path="   ")

    valid = WorkloadPilotSettings(kubeconfig_path="  ~/.kube/config  ")
    assert valid.kubeconfig_path == "~/.kube/config"
