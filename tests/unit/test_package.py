"""Smoke tests verifying package structure, typing marker, and core imports."""

from importlib import import_module
from pathlib import Path

import pytest

import workloadpilot


@pytest.mark.unit
def test_package_metadata_and_py_typed() -> None:
    assert isinstance(workloadpilot.__version__, str)
    assert workloadpilot.__version__
    package_dir = Path(workloadpilot.__file__).parent
    assert (package_dir / "py.typed").is_file()


@pytest.mark.unit
@pytest.mark.parametrize(
    "module_name",
    [
        "workloadpilot.domain",
        "workloadpilot.operator",
        "workloadpilot.kubernetes",
        "workloadpilot.api",
        "workloadpilot.observability",
    ],
)
def test_subpackages_importable(module_name: str) -> None:
    module = import_module(module_name)
    assert module.__name__ == module_name


@pytest.mark.unit
@pytest.mark.parametrize(
    "dependency_name",
    [
        "fastapi",
        "kopf",
        "kubernetes",
        "prometheus_client",
        "pydantic",
        "pydantic_settings",
        "yaml",
    ],
)
def test_core_dependencies_importable(dependency_name: str) -> None:
    module = import_module(dependency_name)
    assert module.__name__ == dependency_name
