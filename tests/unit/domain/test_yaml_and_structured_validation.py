"""Unit tests for hardened YAML parsing and structured validation primitives."""

import pytest

from workloadpilot.domain.models import BatchWorkflow
from workloadpilot.domain.validation import (
    DomainValidationError,
    ValidationIssue,
    ValidationResult,
    ValidationSeverity,
    WorkflowValidationError,
    parse_workflow_yaml_dict,
)


@pytest.mark.unit
def test_parse_workflow_yaml_dict_accepts_valid_mapping() -> None:
    raw = """
    apiVersion: workflows.workloadpilot.dev/v1alpha1
    kind: BatchWorkflow
    metadata:
      name: valid-wf
    spec:
      stages:
        - name: step-1
          image: python:3.12-slim
    """
    parsed = parse_workflow_yaml_dict(raw)
    assert parsed["metadata"]["name"] == "valid-wf"
    wf = BatchWorkflow.from_yaml(raw)
    assert wf.metadata.name == "valid-wf"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw_yaml", "expected_code"),
    [
        ("", "YAML_EMPTY"),
        ("   \n\t  ", "YAML_EMPTY"),
        ("---\n# only comments\n", "YAML_EMPTY"),
        ("spec:\n  stages: [1, 2\n", "YAML_SYNTAX_ERROR"),
        (
            "metadata:\n  name: a\n  name: b\n",
            "YAML_DUPLICATE_KEY",
        ),
        (
            "spec:\n  stages:\n    - name: s1\n      image: alpine\n      image: busybox\n",
            "YAML_DUPLICATE_KEY",
        ),
        (
            "---\nkind: BatchWorkflow\n---\nkind: BatchWorkflow\n",
            "YAML_MULTI_DOCUMENT",
        ),
        ("- item1\n- item2\n", "YAML_ROOT_NOT_MAPPING"),
        ('"just-a-string"\n', "YAML_ROOT_NOT_MAPPING"),
        ("!!python/object/apply:os.system ['echo hi']\n", "YAML_SYNTAX_ERROR"),
    ],
)
def test_parse_workflow_yaml_dict_rejects_malformed_inputs(
    raw_yaml: str,
    expected_code: str,
) -> None:
    with pytest.raises(DomainValidationError) as exc_info:
        parse_workflow_yaml_dict(raw_yaml)
    assert exc_info.value.code == expected_code


@pytest.mark.unit
def test_parse_workflow_yaml_dict_rejects_non_string_and_unhashable_keys() -> None:
    with pytest.raises(DomainValidationError) as exc_info:
        parse_workflow_yaml_dict(123)  # type: ignore[arg-type]
    assert exc_info.value.code == "YAML_INVALID_TYPE"

    with pytest.raises(DomainValidationError) as exc_info:
        parse_workflow_yaml_dict("{[1, 2]: value}\n")
    assert exc_info.value.code == "YAML_SYNTAX_ERROR"


@pytest.mark.unit
def test_validation_result_error_and_warning_semantics() -> None:
    warning = ValidationIssue(
        code="NO_TIMEOUT",
        severity=ValidationSeverity.WARNING,
        field_path="spec.timeoutSeconds",
        message="No explicit workflow timeout specified",
    )
    warn_only = ValidationResult.from_issues([warning])
    assert warn_only.valid is True
    assert warn_only.warnings == [warning]
    assert warn_only.errors == []

    error = ValidationIssue(
        code="INVALID_NAME",
        severity=ValidationSeverity.ERROR,
        field_path="metadata.name",
        message="Invalid name",
    )
    with_error = ValidationResult.from_issues([warning, error])
    assert with_error.valid is False
    assert with_error.warnings == [warning]
    assert with_error.errors == [error]

    exc = WorkflowValidationError(with_error)
    assert exc.result == with_error
    assert "[INVALID_NAME] metadata.name: Invalid name" in str(exc)
