"""Deterministic domain validation helpers for BatchWorkflow definitions."""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Protocol

import yaml
from pydantic import BaseModel, ConfigDict

if TYPE_CHECKING:
    from workloadpilot.domain.models import ResourceQuantities, ResourceRequirements

# Kubernetes DNS-1123 label: lowercase alphanumeric and '-', 1..63 chars.
DNS_LABEL_MAX_LENGTH = 63
DNS_LABEL_PATTERN = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")

# Kubernetes DNS-1123 subdomain: dot-separated DNS-1123 labels, 1..253 chars.
DNS_SUBDOMAIN_MAX_LENGTH = 253
DNS_SUBDOMAIN_PATTERN = re.compile(
    r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
)

# Kubernetes label/annotation name segment & label value: 1..63 chars, alphanumeric ends.
K8S_NAME_SEGMENT_MAX_LENGTH = 63
K8S_NAME_SEGMENT_PATTERN = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9_.-]*[A-Za-z0-9])?$")

# Kubernetes Job names propagate into pod label `batch.kubernetes.io/job-name` (max 63 chars).
JOB_NAME_MAX_LENGTH = 63

# Standard POSIX / Kubernetes environment variable identifier.
ENV_VAR_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Conservative OCI/Docker image reference pattern:
# [registry[:port]/][namespace/]repo[:tag][@sha256:digest]
IMAGE_REF_PATTERN = re.compile(
    r"^(?:[a-zA-Z0-9.-]+(?::[0-9]+)?/)?"
    r"[a-z0-9]+(?:[._-][a-z0-9]+)*(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*"
    r"(?::[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127})?"
    r"(?:@sha256:[a-fA-F0-9]{64})?$"
)

_CPU_MILLICORE_PATTERN = re.compile(r"^(\d+)m$")
_CPU_DECIMAL_PATTERN = re.compile(r"^(?:\d+(?:\.\d+)?|\.\d+)$")
_MEMORY_PATTERN = re.compile(r"^(\d+(?:\.\d+)?)(Ki|Mi|Gi|Ti|Pi|Ei|K|M|G|T|P|E)?$")

_MEMORY_MULTIPLIERS: dict[str, int] = {
    "": 1,
    "K": 1000,
    "M": 1000**2,
    "G": 1000**3,
    "T": 1000**4,
    "P": 1000**5,
    "E": 1000**6,
    "Ki": 1024,
    "Mi": 1024**2,
    "Gi": 1024**3,
    "Ti": 1024**4,
    "Pi": 1024**5,
    "Ei": 1024**6,
}


class DomainValidationError(ValueError):
    """Raised when a workflow specification violates domain invariants."""

    def __init__(self, message: str, *, code: str = "DOMAIN_VALIDATION_ERROR") -> None:
        super().__init__(message)
        self.code = code


def ensure_utc_datetime(value: datetime, *, field_name: str = "datetime") -> datetime:
    """Validate that a datetime is timezone-aware and normalize it to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise DomainValidationError(
            f"{field_name} must be a timezone-aware UTC datetime",
            code="NAIVE_DATETIME",
        )
    return value.astimezone(UTC)


class ValidationSeverity(StrEnum):
    """Severity level for structured domain validation findings."""

    ERROR = "error"
    WARNING = "warning"


class ValidationIssue(BaseModel):
    """Single structured validation error or warning with stable code and path."""

    model_config = ConfigDict(frozen=True)

    code: str
    severity: ValidationSeverity
    field_path: str
    message: str


class ValidationResult(BaseModel):
    """Aggregated outcome of domain validation across a workflow."""

    model_config = ConfigDict(frozen=True)

    valid: bool
    issues: tuple[ValidationIssue, ...] = ()

    @property
    def errors(self) -> list[ValidationIssue]:
        """Return all error-severity issues."""
        return [issue for issue in self.issues if issue.severity == ValidationSeverity.ERROR]

    @property
    def warnings(self) -> list[ValidationIssue]:
        """Return all warning-severity issues."""
        return [issue for issue in self.issues if issue.severity == ValidationSeverity.WARNING]

    @classmethod
    def from_issues(cls, issues: Sequence[ValidationIssue]) -> ValidationResult:
        """Build a ValidationResult where valid is True iff zero errors exist."""
        issue_tuple = tuple(issues)
        has_errors = any(i.severity == ValidationSeverity.ERROR for i in issue_tuple)
        return cls(valid=not has_errors, issues=issue_tuple)


class WorkflowValidationError(DomainValidationError):
    """Raised when structured validation fails and an exception is requested."""

    def __init__(self, result: ValidationResult) -> None:
        summary = "; ".join(
            f"[{issue.code}] {issue.field_path}: {issue.message}" for issue in result.errors
        )
        super().__init__(summary or "Workflow validation failed", code="WORKFLOW_VALIDATION_ERROR")
        self.result = result


class _DuplicateYamlKeyError(yaml.constructor.ConstructorError):
    """Internal YAML error raised when duplicate keys appear in a YAML mapping."""


class _DuplicateKeySafeLoader(yaml.SafeLoader):
    """SafeLoader subclass that rejects duplicate keys at every nesting depth."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        mapping: dict[Any, Any] = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            try:
                is_duplicate = key in mapping
            except TypeError as exc:
                raise yaml.constructor.ConstructorError(
                    "while constructing a mapping",
                    node.start_mark,
                    f"found unhashable key {key!r}",
                    key_node.start_mark,
                ) from exc
            if is_duplicate:
                raise _DuplicateYamlKeyError(
                    "while constructing a mapping",
                    node.start_mark,
                    f"found duplicate key {key!r}",
                    key_node.start_mark,
                )
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


def parse_workflow_yaml_dict(raw_yaml: str) -> dict[str, Any]:
    """Safely parse a single-document YAML mapping while rejecting duplicate keys."""
    if not isinstance(raw_yaml, str):
        raise DomainValidationError(
            "BatchWorkflow YAML input must be a string",
            code="YAML_INVALID_TYPE",
        )
    if not raw_yaml.strip():
        raise DomainValidationError("BatchWorkflow YAML input must not be empty", code="YAML_EMPTY")

    try:
        documents = list(yaml.load_all(raw_yaml, Loader=_DuplicateKeySafeLoader))
    except _DuplicateYamlKeyError as exc:
        raise DomainValidationError(
            f"BatchWorkflow YAML contains a duplicate key: {exc.problem}",
            code="YAML_DUPLICATE_KEY",
        ) from exc
    except yaml.YAMLError as exc:
        raise DomainValidationError(
            f"Malformed BatchWorkflow YAML: {exc}",
            code="YAML_SYNTAX_ERROR",
        ) from exc

    if not documents or (len(documents) == 1 and documents[0] is None):
        raise DomainValidationError("BatchWorkflow YAML document is empty", code="YAML_EMPTY")
    if len(documents) > 1:
        raise DomainValidationError(
            "BatchWorkflow YAML must contain a single document (multi-document rejected)",
            code="YAML_MULTI_DOCUMENT",
        )

    root = documents[0]
    if not isinstance(root, dict):
        raise DomainValidationError(
            "BatchWorkflow YAML root must be a mapping",
            code="YAML_ROOT_NOT_MAPPING",
        )
    return root


class StageLike(Protocol):
    """Minimal structural protocol for stage dependency reference validation."""

    @property
    def name(self) -> str: ...

    @property
    def depends_on(self) -> Sequence[str]: ...


class NormalizedResourceQuantities(BaseModel):
    """Canonical integer resource values (millicores for CPU, bytes for memory)."""

    model_config = ConfigDict(frozen=True)

    cpu_millicores: int | None = None
    memory_bytes: int | None = None


class NormalizedResources(BaseModel):
    """Canonical normalized resource requests and limits for a stage."""

    model_config = ConfigDict(frozen=True)

    requests: NormalizedResourceQuantities | None = None
    limits: NormalizedResourceQuantities | None = None


def validate_dns_subdomain(value: str, field_name: str = "subdomain") -> str:
    """Validate a Kubernetes DNS-1123 subdomain identifier (1..253 chars)."""
    if not isinstance(value, str):
        raise DomainValidationError(f"{field_name} must be a string", code="INVALID_SUBDOMAIN")
    stripped = value.strip()
    if not stripped:
        raise DomainValidationError(f"{field_name} must not be empty", code="INVALID_SUBDOMAIN")
    if len(stripped) > DNS_SUBDOMAIN_MAX_LENGTH:
        raise DomainValidationError(
            f"{field_name} '{stripped}' exceeds {DNS_SUBDOMAIN_MAX_LENGTH} characters",
            code="INVALID_SUBDOMAIN",
        )
    if not DNS_SUBDOMAIN_PATTERN.match(stripped):
        raise DomainValidationError(
            f"{field_name} '{stripped}' must match DNS-1123 subdomain format",
            code="INVALID_SUBDOMAIN",
        )
    return stripped


def _validate_k8s_qualified_key(key: str, *, kind: str) -> str:
    """Validate a Kubernetes label or annotation key ([dns-subdomain/]name-segment)."""
    if not isinstance(key, str):
        raise DomainValidationError(
            f"{kind} key must be a string",
            code=f"INVALID_{kind.upper()}_KEY",
        )
    if not key or key.strip() != key:
        raise DomainValidationError(
            f"{kind} key '{key}' must be non-empty without surrounding whitespace",
            code=f"INVALID_{kind.upper()}_KEY",
        )
    parts = key.split("/")
    if len(parts) > 2:
        raise DomainValidationError(
            f"{kind} key '{key}' must contain at most one '/' separator",
            code=f"INVALID_{kind.upper()}_KEY",
        )
    if len(parts) == 2:
        prefix, name = parts
        if not prefix or not name:
            raise DomainValidationError(
                f"{kind} key '{key}' must have non-empty prefix and name around '/'",
                code=f"INVALID_{kind.upper()}_KEY",
            )
        validate_dns_subdomain(prefix, field_name=f"{kind} key prefix")
    else:
        name = parts[0]

    if len(name) > K8S_NAME_SEGMENT_MAX_LENGTH or not K8S_NAME_SEGMENT_PATTERN.match(name):
        raise DomainValidationError(
            f"{kind} key name '{name}' must be 1..63 chars of [A-Za-z0-9_.-] "
            "starting and ending with alphanumeric",
            code=f"INVALID_{kind.upper()}_KEY",
        )
    return key


def validate_k8s_label_key(key: str) -> str:
    """Validate a Kubernetes metadata label key."""
    return _validate_k8s_qualified_key(key, kind="label")


def validate_k8s_label_value(value: str) -> str:
    """Validate a Kubernetes metadata label value (empty or 1..63 label chars)."""
    if not isinstance(value, str):
        raise DomainValidationError("label value must be a string", code="INVALID_LABEL_VALUE")
    if value == "":
        return value
    if len(value) > K8S_NAME_SEGMENT_MAX_LENGTH or not K8S_NAME_SEGMENT_PATTERN.match(value):
        raise DomainValidationError(
            f"label value '{value}' must be empty or 1..63 chars of [A-Za-z0-9_.-] "
            "starting and ending with alphanumeric",
            code="INVALID_LABEL_VALUE",
        )
    return value


def validate_k8s_annotation_key(key: str) -> str:
    """Validate a Kubernetes metadata annotation key."""
    return _validate_k8s_qualified_key(key, kind="annotation")


def validate_job_name(job_name: str) -> str:
    """Validate a Kubernetes Job name (DNS-1123 subdomain, <= 63 chars for Pod label safety)."""
    if not isinstance(job_name, str) or not job_name.strip():
        raise DomainValidationError("job name must not be empty", code="INVALID_JOB_NAME")
    stripped = job_name.strip()
    if len(stripped) > JOB_NAME_MAX_LENGTH:
        raise DomainValidationError(
            f"generated Job name '{stripped}' ({len(stripped)} chars) exceeds "
            f"Kubernetes {JOB_NAME_MAX_LENGTH}-character limit",
            code="JOB_NAME_TOO_LONG",
        )
    if not DNS_SUBDOMAIN_PATTERN.match(stripped):
        raise DomainValidationError(
            f"Job name '{stripped}' must match Kubernetes DNS-1123 subdomain format",
            code="INVALID_JOB_NAME",
        )
    return stripped


def format_job_name(workflow_name: str, stage_name: str, attempt: int = 1) -> str:
    """Build and validate the deterministic Kubernetes Job name for a stage attempt."""
    if attempt < 1:
        raise DomainValidationError("attempt must be >= 1", code="INVALID_ATTEMPT")
    wf = validate_dns_subdomain(workflow_name, field_name="metadata.name")
    stage = validate_dns_label(stage_name, field_name="stage.name")
    candidate = f"{wf}-{stage}-{attempt}"
    return validate_job_name(candidate)


def validate_dns_label(value: str, field_name: str = "name") -> str:
    """Validate and normalize a Kubernetes DNS-1123 label identifier."""
    if not isinstance(value, str):
        raise DomainValidationError(f"{field_name} must be a string")
    stripped = value.strip()
    if not stripped:
        raise DomainValidationError(f"{field_name} must not be empty")
    if len(stripped) > DNS_LABEL_MAX_LENGTH:
        raise DomainValidationError(
            f"{field_name} '{stripped}' exceeds {DNS_LABEL_MAX_LENGTH} characters"
        )
    if not DNS_LABEL_PATTERN.match(stripped):
        raise DomainValidationError(
            f"{field_name} '{stripped}' must match DNS-1123 label format "
            "(lowercase alphanumeric and '-', starting/ending with alphanumeric)"
        )
    return stripped


def validate_env_var_name(value: str) -> str:
    """Validate a POSIX/Kubernetes environment variable name."""
    if not isinstance(value, str):
        raise DomainValidationError("environment variable name must be a string")
    stripped = value.strip()
    if not stripped:
        raise DomainValidationError("environment variable name must not be empty")
    if not ENV_VAR_NAME_PATTERN.match(stripped):
        raise DomainValidationError(
            f"environment variable name '{stripped}' must match ^[A-Za-z_][A-Za-z0-9_]*$"
        )
    return stripped


def validate_image_reference(value: str) -> str:
    """Validate a container image reference string."""
    if not isinstance(value, str):
        raise DomainValidationError("container image must be a string")
    stripped = value.strip()
    if not stripped:
        raise DomainValidationError("container image must not be empty")
    if any(ch.isspace() for ch in stripped):
        raise DomainValidationError(f"container image '{stripped}' must not contain whitespace")
    if not IMAGE_REF_PATTERN.match(stripped):
        raise DomainValidationError(
            f"container image '{stripped}' is not a valid OCI/Docker image reference"
        )
    return stripped


def parse_cpu_millicores(value: str) -> int:
    """Parse a Kubernetes CPU quantity (e.g. '250m', '0.5', '2') into integer millicores."""
    if not isinstance(value, str):
        raise DomainValidationError("cpu quantity must be a string")
    stripped = value.strip()
    if not stripped:
        raise DomainValidationError("cpu quantity must not be empty")

    milli_match = _CPU_MILLICORE_PATTERN.match(stripped)
    if milli_match:
        millicores = int(milli_match.group(1))
        if millicores <= 0:
            raise DomainValidationError(f"cpu quantity '{stripped}' must be greater than 0")
        return millicores

    if _CPU_DECIMAL_PATTERN.match(stripped):
        try:
            cores = Decimal(stripped)
        except InvalidOperation as exc:
            raise DomainValidationError(f"invalid cpu quantity '{stripped}'") from exc
        if cores <= 0:
            raise DomainValidationError(f"cpu quantity '{stripped}' must be greater than 0")
        millicores_decimal = cores * Decimal(1000)
        if millicores_decimal != millicores_decimal.to_integral_value():
            raise DomainValidationError(
                f"cpu quantity '{stripped}' has precision finer than 1m (1 millicore)"
            )
        return int(millicores_decimal)

    raise DomainValidationError(f"invalid cpu quantity '{stripped}'")


def parse_memory_bytes(value: str) -> int:
    """Parse a Kubernetes memory quantity (e.g. '128Mi', '1Gi', '512M') into bytes."""
    if not isinstance(value, str):
        raise DomainValidationError("memory quantity must be a string")
    stripped = value.strip()
    if not stripped:
        raise DomainValidationError("memory quantity must not be empty")

    match = _MEMORY_PATTERN.match(stripped)
    if not match:
        raise DomainValidationError(f"invalid memory quantity '{stripped}'")

    number_str, unit = match.group(1), match.group(2) or ""
    try:
        magnitude = Decimal(number_str)
    except InvalidOperation as exc:
        raise DomainValidationError(f"invalid memory quantity '{stripped}'") from exc

    if magnitude <= 0:
        raise DomainValidationError(f"memory quantity '{stripped}' must be greater than 0")

    exact_bytes = magnitude * Decimal(_MEMORY_MULTIPLIERS[unit])
    total_bytes = int(exact_bytes)
    if total_bytes <= 0:
        raise DomainValidationError(f"memory quantity '{stripped}' must be greater than 0 bytes")
    if exact_bytes != Decimal(total_bytes):
        raise DomainValidationError(
            f"memory quantity '{stripped}' does not resolve to an exact integer number of bytes"
        )
    return total_bytes


def normalize_resource_quantities(quantities: ResourceQuantities) -> NormalizedResourceQuantities:
    """Convert ResourceQuantities into exact integer millicores and bytes."""
    return NormalizedResourceQuantities(
        cpu_millicores=(
            parse_cpu_millicores(quantities.cpu) if quantities.cpu is not None else None
        ),
        memory_bytes=(
            parse_memory_bytes(quantities.memory) if quantities.memory is not None else None
        ),
    )


def normalize_stage_resources(
    resources: ResourceRequirements | None,
) -> NormalizedResources | None:
    """Normalize a stage's ResourceRequirements into canonical integer millicores/bytes."""
    if resources is None:
        return None
    return NormalizedResources(
        requests=(
            normalize_resource_quantities(resources.requests)
            if resources.requests is not None
            else None
        ),
        limits=(
            normalize_resource_quantities(resources.limits)
            if resources.limits is not None
            else None
        ),
    )


def validate_resource_bounds(
    *,
    requests_cpu: str | None,
    requests_memory: str | None,
    limits_cpu: str | None,
    limits_memory: str | None,
) -> None:
    """Verify individual resource syntax and ensure requests do not exceed limits."""
    req_cpu_m = parse_cpu_millicores(requests_cpu) if requests_cpu is not None else None
    lim_cpu_m = parse_cpu_millicores(limits_cpu) if limits_cpu is not None else None
    if req_cpu_m is not None and lim_cpu_m is not None and req_cpu_m > lim_cpu_m:
        raise DomainValidationError(
            f"cpu request ({requests_cpu}) must not exceed cpu limit ({limits_cpu})"
        )

    req_mem_b = parse_memory_bytes(requests_memory) if requests_memory is not None else None
    lim_mem_b = parse_memory_bytes(limits_memory) if limits_memory is not None else None
    if req_mem_b is not None and lim_mem_b is not None and req_mem_b > lim_mem_b:
        raise DomainValidationError(
            f"memory request ({requests_memory}) must not exceed memory limit ({limits_memory})"
        )


def validate_finite_multiplier(value: float) -> float:
    """Ensure backoff multiplier is finite and within valid bounds."""
    if not math.isfinite(value):
        raise DomainValidationError("backoff_multiplier must be a finite number")
    if value < 1.0 or value > 10.0:
        raise DomainValidationError("backoff_multiplier must be between 1.0 and 10.0")
    return value


def validate_stage_references(stages: Sequence[StageLike]) -> None:
    """Validate stage uniqueness and stage dependency references (without DAG cycle checks)."""
    if not stages:
        raise DomainValidationError(
            "workflow must define at least one stage",
            code="DAG_EMPTY_WORKFLOW",
        )

    stage_names: list[str] = []
    seen_names: set[str] = set()
    for stage in stages:
        if stage.name in seen_names:
            raise DomainValidationError(
                f"duplicate stage name '{stage.name}'",
                code="DAG_DUPLICATE_STAGE",
            )
        seen_names.add(stage.name)
        stage_names.append(stage.name)

    known_names = set(stage_names)
    for stage in stages:
        seen_deps: set[str] = set()
        for dep in stage.depends_on:
            if dep == stage.name:
                raise DomainValidationError(
                    f"stage '{stage.name}' must not depend on itself",
                    code="DAG_SELF_DEPENDENCY",
                )
            if dep in seen_deps:
                raise DomainValidationError(
                    f"stage '{stage.name}' declares duplicate dependency '{dep}'",
                    code="DAG_DUPLICATE_DEPENDENCY",
                )
            seen_deps.add(dep)
            if dep not in known_names:
                raise DomainValidationError(
                    f"stage '{stage.name}' depends on unknown stage '{dep}'",
                    code="DAG_UNKNOWN_DEPENDENCY",
                )


__all__ = [
    "DNS_LABEL_MAX_LENGTH",
    "DNS_LABEL_PATTERN",
    "DNS_SUBDOMAIN_MAX_LENGTH",
    "DNS_SUBDOMAIN_PATTERN",
    "ENV_VAR_NAME_PATTERN",
    "IMAGE_REF_PATTERN",
    "JOB_NAME_MAX_LENGTH",
    "K8S_NAME_SEGMENT_MAX_LENGTH",
    "K8S_NAME_SEGMENT_PATTERN",
    "DomainValidationError",
    "NormalizedResourceQuantities",
    "NormalizedResources",
    "StageLike",
    "ValidationIssue",
    "ValidationResult",
    "ValidationSeverity",
    "WorkflowValidationError",
    "ensure_utc_datetime",
    "format_job_name",
    "normalize_resource_quantities",
    "normalize_stage_resources",
    "parse_cpu_millicores",
    "parse_memory_bytes",
    "parse_workflow_yaml_dict",
    "validate_dns_label",
    "validate_dns_subdomain",
    "validate_env_var_name",
    "validate_finite_multiplier",
    "validate_image_reference",
    "validate_job_name",
    "validate_k8s_annotation_key",
    "validate_k8s_label_key",
    "validate_k8s_label_value",
    "validate_resource_bounds",
    "validate_stage_references",
]
