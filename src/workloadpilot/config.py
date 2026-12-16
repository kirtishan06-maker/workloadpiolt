"""Application-wide typed configuration powered by Pydantic Settings."""

from enum import StrEnum
from functools import lru_cache

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from workloadpilot.operator.settings import OperatorSettings


class Environment(StrEnum):
    """Deployment environment identifiers."""

    DEVELOPMENT = "development"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


class LogLevel(StrEnum):
    """Supported logging severity levels."""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class LogFormat(StrEnum):
    """Supported log serialization formats."""

    JSON = "json"
    CONSOLE = "console"


class ApiSettings(BaseSettings):
    """Configuration for the FastAPI operational backend."""

    model_config = SettingsConfigDict(
        env_prefix="WORKLOADPILOT_API_",
        extra="ignore",
        frozen=True,
    )

    host: str = Field(default="127.0.0.1", min_length=1)
    port: int = Field(default=8000, ge=1, le=65535)
    cors_origins: list[str] = Field(
        default_factory=lambda: ["http://localhost:5173"],
    )
    page_size_default: int = Field(default=20, ge=1, le=200)
    page_size_max: int = Field(default=100, ge=1, le=500)

    @model_validator(mode="after")
    def _validate_pagination_bounds(self) -> "ApiSettings":
        if self.page_size_default > self.page_size_max:
            raise ValueError("page_size_default must be <= page_size_max")
        return self


class ObservabilitySettings(BaseSettings):
    """Configuration for structured logging and Prometheus metrics."""

    model_config = SettingsConfigDict(
        env_prefix="WORKLOADPILOT_OBS_",
        extra="ignore",
        frozen=True,
    )

    log_level: LogLevel = Field(default=LogLevel.INFO)
    log_format: LogFormat = Field(default=LogFormat.JSON)
    metrics_enabled: bool = Field(default=True)
    metrics_port: int = Field(default=9090, ge=1, le=65535)

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("log_format", mode="before")
    @classmethod
    def _normalize_log_format(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value


class WorkloadPilotSettings(BaseSettings):
    """Root application configuration for WorkloadPilot components."""

    model_config = SettingsConfigDict(
        env_prefix="WORKLOADPILOT_",
        env_nested_delimiter="__",
        extra="ignore",
        frozen=True,
    )

    app_name: str = Field(default="workloadpilot", min_length=1)
    environment: Environment = Field(default=Environment.DEVELOPMENT)
    kubeconfig_path: str | None = Field(default=None)
    in_cluster: bool = Field(default=False)

    operator: OperatorSettings = Field(default_factory=OperatorSettings)
    api: ApiSettings = Field(default_factory=ApiSettings)
    observability: ObservabilitySettings = Field(default_factory=ObservabilitySettings)

    @field_validator("kubeconfig_path")
    @classmethod
    def _validate_kubeconfig_path(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("kubeconfig_path must not be empty when specified")
        return stripped


@lru_cache(maxsize=1)
def get_settings() -> WorkloadPilotSettings:
    """Return cached application settings loaded from environment variables."""
    return WorkloadPilotSettings()


def clear_settings_cache() -> None:
    """Clear cached settings (intended for tests and reloads)."""
    get_settings.cache_clear()


__all__ = [
    "ApiSettings",
    "Environment",
    "LogFormat",
    "LogLevel",
    "ObservabilitySettings",
    "OperatorSettings",
    "WorkloadPilotSettings",
    "clear_settings_cache",
    "get_settings",
]
