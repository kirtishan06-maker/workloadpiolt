"""Operator-specific runtime settings."""

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class OperatorSettings(BaseSettings):
    """Configuration for the WorkloadPilot Kopf operator."""

    model_config = SettingsConfigDict(
        env_prefix="WORKLOADPILOT_OPERATOR_",
        extra="ignore",
        frozen=True,
    )

    namespace: str | None = Field(
        default=None,
        description="Optional single namespace to watch. None watches all namespaces.",
    )
    max_concurrent_workflows: int = Field(
        default=10,
        ge=1,
        le=500,
        description="Maximum number of concurrently executing workflows.",
    )
    max_concurrent_stages_per_workflow: int = Field(
        default=4,
        ge=1,
        le=100,
        description="Default maximum concurrent stage Jobs per workflow.",
    )
    reconcile_interval_seconds: int = Field(
        default=30,
        ge=1,
        le=3600,
        description="Periodic reconciliation interval in seconds.",
    )
    job_ttl_seconds_after_finished: int | None = Field(
        default=3600,
        ge=0,
        description="Optional TTL for finished Kubernetes Jobs.",
    )
    leader_election_enabled: bool = Field(
        default=True,
        description="Enable Kubernetes leader election when running in-cluster.",
    )
    liveness_port: int = Field(
        default=8080,
        ge=1,
        le=65535,
        description="Port for Kopf health and readiness probe HTTP endpoint.",
    )
    peering_name: str = Field(
        default="workloadpilot-operator",
        min_length=1,
        description="Kopf peering object name used for leader election.",
    )
    job_service_account_name: str | None = Field(
        default=None,
        description="Optional least-privilege ServiceAccount name for stage Jobs.",
    )
    job_read_only_root_filesystem: bool = Field(
        default=True,
        description="Default readOnlyRootFilesystem setting applied to stage Job Pods.",
    )

    @field_validator("namespace")
    @classmethod
    def _validate_namespace(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("namespace must not be empty when specified")
        return stripped

    @field_validator("job_service_account_name")
    @classmethod
    def _validate_job_service_account(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("job_service_account_name must not be empty when specified")
        return stripped
