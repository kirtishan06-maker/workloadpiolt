"""Comprehensive multi-issue domain validator for BatchWorkflow manifests and models."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from pydantic import ValidationError as PydanticValidationError

from workloadpilot.domain.dag import WorkflowDAG
from workloadpilot.domain.models import BatchWorkflow
from workloadpilot.domain.policies import resolve_effective_retry_policy
from workloadpilot.domain.validation import (
    DomainValidationError,
    ValidationIssue,
    ValidationResult,
    ValidationSeverity,
    WorkflowValidationError,
    format_job_name,
    parse_workflow_yaml_dict,
    validate_k8s_annotation_key,
    validate_k8s_label_key,
    validate_k8s_label_value,
)


def _format_error_loc(loc: tuple[int | str, ...]) -> str:
    """Convert a Pydantic error location tuple into a readable dotted/indexed field path."""
    if not loc:
        return "$"
    parts: list[str] = []
    for segment in loc:
        if isinstance(segment, int):
            if parts:
                parts[-1] = f"{parts[-1]}[{segment}]"
            else:
                parts.append(f"[{segment}]")
        else:
            parts.append(segment)
    return ".".join(parts)


def _map_pydantic_error_code(err_type: str) -> str:
    """Map Pydantic error types into stable WorkloadPilot validation error codes."""
    normalized = err_type.upper().replace(".", "_")
    return f"SCHEMA_{normalized}"


def _has_unpinned_image_tag(image: str) -> bool:
    """Return True if an image omits an explicit non-latest tag or sha256 digest."""
    if "@sha256:" in image:
        return False
    repo_and_tag = image.rsplit("/", 1)[-1]
    if ":" not in repo_and_tag:
        return True
    _, tag = repo_and_tag.rsplit(":", 1)
    return tag == "latest"


def validate_workflow(workflow: BatchWorkflow) -> ValidationResult:
    """Run comprehensive domain validation on a BatchWorkflow, returning all issues."""
    issues: list[ValidationIssue] = []

    # 1. Kubernetes metadata label keys & values
    for label_key, label_value in workflow.metadata.labels.items():
        field_path = f"metadata.labels[{label_key!r}]"
        try:
            validate_k8s_label_key(label_key)
        except DomainValidationError as exc:
            issues.append(
                ValidationIssue(
                    code=exc.code,
                    severity=ValidationSeverity.ERROR,
                    field_path=field_path,
                    message=str(exc),
                )
            )
        try:
            validate_k8s_label_value(label_value)
        except DomainValidationError as exc:
            issues.append(
                ValidationIssue(
                    code=exc.code,
                    severity=ValidationSeverity.ERROR,
                    field_path=field_path,
                    message=str(exc),
                )
            )

    # 2. Kubernetes metadata annotation keys
    for annotation_key in workflow.metadata.annotations:
        field_path = f"metadata.annotations[{annotation_key!r}]"
        try:
            validate_k8s_annotation_key(annotation_key)
        except DomainValidationError as exc:
            issues.append(
                ValidationIssue(
                    code=exc.code,
                    severity=ValidationSeverity.ERROR,
                    field_path=field_path,
                    message=str(exc),
                )
            )

    # 3. Workflow-level operational warnings (non-blocking)
    if workflow.spec.suspend:
        issues.append(
            ValidationIssue(
                code="WORKFLOW_SUSPENDED",
                severity=ValidationSeverity.WARNING,
                field_path="spec.suspend",
                message="Workflow is suspended and will not schedule stages until resumed",
            )
        )
    if workflow.spec.timeout_seconds is None:
        issues.append(
            ValidationIssue(
                code="MISSING_WORKFLOW_TIMEOUT",
                severity=ValidationSeverity.WARNING,
                field_path="spec.timeoutSeconds",
                message=(
                    "No explicit workflow timeoutSeconds configured; "
                    "documented bounded default will apply"
                ),
            )
        )

    # 4. Per-stage domain checks (all independent errors/warnings collected)
    for idx, stage in enumerate(workflow.spec.stages):
        stage_prefix = f"spec.stages[{idx}]"

        for cmd_idx, cmd_item in enumerate(stage.command):
            if not cmd_item.strip():
                issues.append(
                    ValidationIssue(
                        code="EMPTY_COMMAND_ITEM",
                        severity=ValidationSeverity.ERROR,
                        field_path=f"{stage_prefix}.command[{cmd_idx}]",
                        message=(
                            f"stage '{stage.name}' command[{cmd_idx}] must not be empty or blank"
                        ),
                    )
                )

        if stage.working_dir is not None and not stage.working_dir.startswith("/"):
            issues.append(
                ValidationIssue(
                    code="RELATIVE_WORKING_DIR",
                    severity=ValidationSeverity.ERROR,
                    field_path=f"{stage_prefix}.workingDir",
                    message=(
                        f"stage '{stage.name}' workingDir '{stage.working_dir}' "
                        "must be an absolute POSIX path starting with '/'"
                    ),
                )
            )

        effective_retry = resolve_effective_retry_policy(stage, workflow.spec)
        max_attempt = 1 + effective_retry.policy.max_retries
        try:
            format_job_name(workflow.metadata.name, stage.name, attempt=max_attempt)
        except DomainValidationError as exc:
            issues.append(
                ValidationIssue(
                    code=exc.code,
                    severity=ValidationSeverity.ERROR,
                    field_path=f"{stage_prefix}.name",
                    message=(
                        f"{exc} (for max attempt {max_attempt} from effective "
                        f"maxRetries={effective_retry.policy.max_retries})"
                    ),
                )
            )

        if stage.resources is None:
            issues.append(
                ValidationIssue(
                    code="MISSING_STAGE_RESOURCES",
                    severity=ValidationSeverity.WARNING,
                    field_path=f"{stage_prefix}.resources",
                    message=f"stage '{stage.name}' does not specify CPU/memory requests or limits",
                )
            )

        if _has_unpinned_image_tag(stage.image):
            issues.append(
                ValidationIssue(
                    code="UNPINNED_IMAGE_TAG",
                    severity=ValidationSeverity.WARNING,
                    field_path=f"{stage_prefix}.image",
                    message=(
                        f"stage '{stage.name}' image '{stage.image}' uses ':latest' or omits an "
                        "explicit immutable tag/digest"
                    ),
                )
            )

    # 5. DAG structure & cycle detection (reusing M03 stage-reference rules)
    try:
        WorkflowDAG.from_stages(workflow.spec.stages)
    except DomainValidationError as exc:
        issues.append(
            ValidationIssue(
                code=exc.code,
                severity=ValidationSeverity.ERROR,
                field_path="spec.stages",
                message=str(exc),
            )
        )

    return ValidationResult.from_issues(issues)


def validate_workflow_dict(data: Mapping[str, Any]) -> ValidationResult:
    """Validate a raw workflow dictionary using structural models + comprehensive rules."""
    if not isinstance(data, Mapping):
        return ValidationResult.from_issues(
            [
                ValidationIssue(
                    code="INVALID_WORKFLOW_TYPE",
                    severity=ValidationSeverity.ERROR,
                    field_path="$",
                    message="BatchWorkflow input must be a mapping",
                )
            ]
        )

    try:
        workflow = BatchWorkflow.model_validate(data)
    except PydanticValidationError as exc:
        schema_issues = [
            ValidationIssue(
                code=_map_pydantic_error_code(err["type"]),
                severity=ValidationSeverity.ERROR,
                field_path=_format_error_loc(err["loc"]),
                message=err["msg"],
            )
            for err in exc.errors()
        ]
        return ValidationResult.from_issues(schema_issues)

    return validate_workflow(workflow)


def validate_workflow_yaml(raw_yaml: str) -> ValidationResult:
    """Safely parse and validate a BatchWorkflow YAML string without raising."""
    try:
        parsed = parse_workflow_yaml_dict(raw_yaml)
    except DomainValidationError as exc:
        return ValidationResult.from_issues(
            [
                ValidationIssue(
                    code=exc.code,
                    severity=ValidationSeverity.ERROR,
                    field_path="$",
                    message=str(exc),
                )
            ]
        )
    return validate_workflow_dict(parsed)


def validate_workflow_or_raise(workflow: BatchWorkflow) -> ValidationResult:
    """Run comprehensive domain validation and raise WorkflowValidationError if invalid."""
    result = validate_workflow(workflow)
    if not result.valid:
        raise WorkflowValidationError(result)
    return result


__all__ = [
    "validate_workflow",
    "validate_workflow_dict",
    "validate_workflow_or_raise",
    "validate_workflow_yaml",
]
