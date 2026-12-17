"""Tests verifying CRD structural OpenAPI v3 schema, model parity, and example manifests."""

from pathlib import Path
from typing import Any

import pytest
import yaml

from workloadpilot.domain import (
    API_GROUP,
    API_VERSION,
    WORKFLOW_KIND,
    BatchWorkflow,
    FailurePolicy,
    PullPolicy,
    StagePhase,
    WorkflowPhase,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
CRD_PATH = REPO_ROOT / "config" / "crd" / "batchworkflows.yaml"
EXAMPLES_DIR = REPO_ROOT / "examples"


def _load_crd() -> dict[str, Any]:
    raw = yaml.safe_load(CRD_PATH.read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    return raw


def _walk_schema_nodes(node: Any, path: str = "root") -> list[tuple[str, dict[str, Any]]]:
    nodes: list[tuple[str, dict[str, Any]]] = []
    if isinstance(node, dict):
        nodes.append((path, node))
        for key, value in node.items():
            nodes.extend(_walk_schema_nodes(value, f"{path}.{key}"))
    elif isinstance(node, list):
        for idx, item in enumerate(node):
            nodes.extend(_walk_schema_nodes(item, f"{path}[{idx}]"))
    return nodes


@pytest.mark.unit
def test_crd_metadata_names_and_subresources() -> None:
    crd = _load_crd()
    assert crd["apiVersion"] == "apiextensions.k8s.io/v1"
    assert crd["kind"] == "CustomResourceDefinition"
    assert API_GROUP == "workflows.workloadpilot.dev"
    assert crd["metadata"]["name"] == "batchworkflows.workflows.workloadpilot.dev"

    spec = crd["spec"]
    assert spec["group"] == "workflows.workloadpilot.dev"
    assert spec["scope"] == "Namespaced"
    assert spec["names"]["kind"] == WORKFLOW_KIND
    assert spec["names"]["plural"] == "batchworkflows"
    assert spec["names"]["singular"] == "batchworkflow"

    versions = spec["versions"]
    assert len(versions) == 1
    v1alpha1 = versions[0]
    assert v1alpha1["name"] == API_VERSION
    assert v1alpha1["served"] is True
    assert v1alpha1["storage"] is True
    assert v1alpha1["subresources"] == {"status": {}}


@pytest.mark.unit
def test_crd_structural_openapi_schema_rules_and_model_parity() -> None:
    crd = _load_crd()
    schema = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]

    # Kubernetes apiextensions.k8s.io/v1 forbids combining properties and additionalProperties
    # on the same schema object.
    for path, node in _walk_schema_nodes(schema):
        if "properties" in node:
            assert "additionalProperties" not in node, (
                f"CRD node at {path} combines properties and additionalProperties"
            )

    spec_props = schema["properties"]["spec"]["properties"]
    assert schema["properties"]["spec"]["required"] == ["stages"]
    assert set(spec_props["failurePolicy"]["enum"]) == {p.value for p in FailurePolicy}
    assert spec_props["maxParallelStages"]["minimum"] == 1
    assert spec_props["maxParallelStages"]["maximum"] == 100
    assert spec_props["maxParallelStages"]["default"] == 4

    stage_schema = spec_props["stages"]["items"]
    assert set(stage_schema["required"]) == {"name", "image"}
    stage_props = stage_schema["properties"]
    assert set(stage_props["imagePullPolicy"]["enum"]) == {p.value for p in PullPolicy}

    status_props = schema["properties"]["status"]["properties"]
    assert set(status_props["phase"]["enum"]) == {p.value for p in WorkflowPhase}
    stage_status_props = status_props["stages"]["additionalProperties"]["properties"]
    assert set(stage_status_props["phase"]["enum"]) == {p.value for p in StagePhase}
    assert {"attemptStartedAt", "attemptFinishedAt", "nextRetryAt"}.issubset(
        stage_status_props.keys()
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "example_path",
    sorted(EXAMPLES_DIR.glob("*.yaml")),
    ids=lambda path: path.name,
)
def test_example_manifests_validate_and_match_crd_fields(example_path: Path) -> None:
    raw_yaml = example_path.read_text(encoding="utf-8")
    workflow = BatchWorkflow.from_yaml(raw_yaml)
    assert workflow.api_version == f"{API_GROUP}/{API_VERSION}"
    assert workflow.kind == WORKFLOW_KIND
    assert len(workflow.spec.stages) >= 1

    # Verify serialized k8s dict round-trips identically
    serialized = workflow.to_k8s_dict(include_status=False)
    reparsed = BatchWorkflow.model_validate(serialized)
    assert reparsed == workflow

    # Verify M3 comprehensive validation succeeds for every example manifest
    from workloadpilot.domain import validate_workflow_yaml

    result = validate_workflow_yaml(raw_yaml)
    assert result.valid is True
    assert result.errors == []


@pytest.mark.unit
def test_required_example_files_present() -> None:
    names = {path.name for path in EXAMPLES_DIR.glob("*.yaml")}
    assert {
        "sequential-workflow.yaml",
        "parallel-workflow.yaml",
        "retry-resource-workflow.yaml",
    }.issubset(names)
