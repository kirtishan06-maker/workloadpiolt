"""Unit tests for comprehensive multi-issue workflow validation."""

import pytest

from workloadpilot.domain import (
    API_GROUP_VERSION,
    WORKFLOW_KIND,
    BatchWorkflow,
    ValidationSeverity,
    WorkflowMetadata,
    WorkflowSpec,
    WorkflowStage,
    WorkflowValidationError,
    validate_workflow,
    validate_workflow_dict,
    validate_workflow_or_raise,
    validate_workflow_yaml,
)


@pytest.mark.unit
def test_validate_workflow_collects_multiple_independent_errors_and_warnings() -> None:
    wf = BatchWorkflow(
        metadata=WorkflowMetadata(
            name="a" * 50,
            namespace="default",
            labels={"bad key": "-bad-val"},
            annotations={"bad annotation/key/extra": "v"},
        ),
        spec=WorkflowSpec(
            suspend=True,
            timeout_seconds=None,
            stages=[
                WorkflowStage(
                    name="stage-1",
                    image="alpine",
                    command=[""],
                    working_dir="relative/path",
                ),
                WorkflowStage(
                    name="very-long-stage-name-12",
                    image="localhost:5000/team/runner:latest",
                    depends_on=["stage-1"],
                ),
            ],
        ),
    )

    result = validate_workflow(wf)
    assert result.valid is False

    error_codes = {issue.code for issue in result.errors}
    assert {
        "INVALID_LABEL_KEY",
        "INVALID_LABEL_VALUE",
        "INVALID_ANNOTATION_KEY",
        "EMPTY_COMMAND_ITEM",
        "RELATIVE_WORKING_DIR",
        "JOB_NAME_TOO_LONG",
    }.issubset(error_codes)

    error_paths = {issue.field_path for issue in result.errors}
    assert "spec.stages[0].command[0]" in error_paths
    assert "spec.stages[0].workingDir" in error_paths
    assert "spec.stages[1].name" in error_paths

    warning_codes = {issue.code for issue in result.warnings}
    assert {
        "WORKFLOW_SUSPENDED",
        "MISSING_WORKFLOW_TIMEOUT",
        "MISSING_STAGE_RESOURCES",
        "UNPINNED_IMAGE_TAG",
    }.issubset(warning_codes)


@pytest.mark.unit
def test_warnings_alone_keep_valid_true() -> None:
    wf = BatchWorkflow(
        metadata=WorkflowMetadata(name="warn-wf"),
        spec=WorkflowSpec(
            suspend=True,
            stages=[WorkflowStage(name="run", image="python:latest")],
        ),
    )
    result = validate_workflow(wf)
    assert result.valid is True
    assert result.errors == []
    assert len(result.warnings) == 4
    assert all(w.severity == ValidationSeverity.WARNING for w in result.warnings)

    # validate_workflow_or_raise succeeds when only warnings exist
    assert validate_workflow_or_raise(wf) == result


@pytest.mark.unit
def test_validate_workflow_or_raise_raises_with_structured_result() -> None:
    wf = BatchWorkflow(
        metadata=WorkflowMetadata(name="bad-cmd"),
        spec=WorkflowSpec(
            stages=[WorkflowStage(name="run", image="python:3.12-slim", command=["  "])],
        ),
    )
    with pytest.raises(WorkflowValidationError) as exc_info:
        validate_workflow_or_raise(wf)
    assert exc_info.value.result.valid is False
    assert exc_info.value.result.errors[0].code == "EMPTY_COMMAND_ITEM"


@pytest.mark.unit
def test_job_name_budget_accounts_for_effective_retry_attempt_digits() -> None:
    # 40 + 1 + 20 + 1 = 62 prefix chars before attempt number:
    # attempt=1 (maxRetries=0) -> 63 chars (valid);
    # attempt=11 (maxRetries=10) -> 64 chars (exceeds Kubernetes 63-char Job label limit).
    wf_name = "w" * 40
    stage_name = "s" * 20  # 40 + 1 + 20 + 1 = 62 prefix before attempt

    ok_wf = BatchWorkflow.model_validate(
        {
            "apiVersion": API_GROUP_VERSION,
            "kind": WORKFLOW_KIND,
            "metadata": {"name": wf_name},
            "spec": {
                "timeoutSeconds": 600,
                "stages": [
                    {
                        "name": stage_name,
                        "image": "python:3.12-slim",
                        "resources": {"requests": {"cpu": "100m"}},
                        "retryPolicy": {"maxRetries": 0},
                    }
                ],
            },
        }
    )
    assert validate_workflow(ok_wf).valid is True

    too_long_with_retries = BatchWorkflow.model_validate(
        {
            "apiVersion": API_GROUP_VERSION,
            "kind": WORKFLOW_KIND,
            "metadata": {"name": wf_name},
            "spec": {
                "timeoutSeconds": 600,
                "defaultRetryPolicy": {"maxRetries": 10},
                "stages": [
                    {
                        "name": stage_name,
                        "image": "python:3.12-slim",
                        "resources": {"requests": {"cpu": "100m"}},
                    }
                ],
            },
        }
    )
    res = validate_workflow(too_long_with_retries)
    assert res.valid is False
    assert [e.code for e in res.errors] == ["JOB_NAME_TOO_LONG"]
    assert "maxRetries=10" in res.errors[0].message


@pytest.mark.unit
def test_validate_workflow_dict_reports_all_pydantic_errors() -> None:
    bad_dict = {
        "apiVersion": API_GROUP_VERSION,
        "kind": WORKFLOW_KIND,
        "metadata": {"name": "Bad_Name", "namespace": "BAD_NS"},
        "spec": {"maxParallelStages": 0, "stages": []},
    }
    res = validate_workflow_dict(bad_dict)
    assert res.valid is False
    paths = {issue.field_path for issue in res.errors}
    assert "metadata.name" in paths
    assert "metadata.namespace" in paths
    assert "spec.maxParallelStages" in paths
    assert "spec.stages" in paths

    bad_type = validate_workflow_dict(["not", "a", "dict"])  # type: ignore[arg-type]
    assert bad_type.valid is False
    assert bad_type.errors[0].code == "INVALID_WORKFLOW_TYPE"
    assert bad_type.errors[0].field_path == "$"


@pytest.mark.unit
def test_validate_workflow_yaml_never_raises_on_malformed_inputs() -> None:
    for bad_yaml, expected_code in [
        ("", "YAML_EMPTY"),
        ("metadata:\n  name: a\n  name: b\n", "YAML_DUPLICATE_KEY"),
        ("---\na: 1\n---\nb: 2\n", "YAML_MULTI_DOCUMENT"),
        ("spec: [broken\n", "YAML_SYNTAX_ERROR"),
    ]:
        res = validate_workflow_yaml(bad_yaml)
        assert res.valid is False
        assert res.errors[0].code == expected_code
        assert res.errors[0].field_path == "$"


@pytest.mark.unit
def test_subdomain_workflow_name_allowed_when_job_names_stay_within_63_chars() -> None:
    wf = BatchWorkflow(
        metadata=WorkflowMetadata(name="team-a.etl"),
        spec=WorkflowSpec(
            timeout_seconds=600,
            stages=[
                WorkflowStage(
                    name="extract",
                    image="ghcr.io/example/runner@sha256:" + ("a" * 64),
                )
            ],
        ),
    )
    res = validate_workflow(wf)
    assert res.valid is True
    assert res.errors == []
    assert all(w.code != "UNPINNED_IMAGE_TAG" for w in res.warnings)


@pytest.mark.unit
def test_validate_workflow_and_yaml_detect_cycles_alongside_other_issues() -> None:
    cyclic_yaml = """
    apiVersion: workflows.workloadpilot.dev/v1alpha1
    kind: BatchWorkflow
    metadata:
      name: cyclic-wf
      labels:
        bad key: ok
    spec:
      timeoutSeconds: 600
      stages:
        - name: step-a
          image: python:3.12-slim
          dependsOn:
            - step-b
          command: [""]
        - name: step-b
          image: python:3.12-slim
          dependsOn:
            - step-a
    """
    res = validate_workflow_yaml(cyclic_yaml)
    assert res.valid is False
    codes = [issue.code for issue in res.errors]
    assert "INVALID_LABEL_KEY" in codes
    assert "EMPTY_COMMAND_ITEM" in codes
    assert codes.count("DAG_CYCLE_DETECTED") == 1
    cycle_issue = next(issue for issue in res.errors if issue.code == "DAG_CYCLE_DETECTED")
    assert cycle_issue.field_path == "spec.stages"
    assert "step-a -> step-b -> step-a" in cycle_issue.message


@pytest.mark.unit
def test_validate_workflow_dict_does_not_duplicate_stage_reference_errors() -> None:
    bad_dict = {
        "apiVersion": API_GROUP_VERSION,
        "kind": WORKFLOW_KIND,
        "metadata": {"name": "unknown-dep-wf"},
        "spec": {
            "stages": [
                {"name": "step-a", "image": "python:3.12-slim", "dependsOn": ["missing"]},
            ]
        },
    }
    res = validate_workflow_dict(bad_dict)
    assert res.valid is False
    assert len(res.errors) == 1
    assert "unknown stage" in res.errors[0].message
