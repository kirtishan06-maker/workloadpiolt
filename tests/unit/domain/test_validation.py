"""Unit tests for deterministic domain validation helpers."""

from dataclasses import dataclass

import pytest

from workloadpilot.domain.validation import (
    DomainValidationError,
    parse_cpu_millicores,
    parse_memory_bytes,
    validate_dns_label,
    validate_env_var_name,
    validate_finite_multiplier,
    validate_image_reference,
    validate_resource_bounds,
    validate_stage_references,
)


@dataclass
class _DummyStage:
    name: str
    depends_on: list[str]


@pytest.mark.unit
@pytest.mark.parametrize("label", ["a", "stage-1", "download-dataset", "x" * 63])
def test_validate_dns_label_accepts_valid_labels(label: str) -> None:
    assert validate_dns_label(label) == label


@pytest.mark.unit
@pytest.mark.parametrize(
    ("label", "match"),
    [
        ("", "must not be empty"),
        ("   ", "must not be empty"),
        ("x" * 64, "exceeds 63 characters"),
        ("UpperCase", "DNS-1123"),
        ("-leading", "DNS-1123"),
        ("trailing-", "DNS-1123"),
        ("under_score", "DNS-1123"),
    ],
)
def test_validate_dns_label_rejects_invalid_labels(label: str, match: str) -> None:
    with pytest.raises(DomainValidationError, match=match):
        validate_dns_label(label)


@pytest.mark.unit
def test_validate_dns_label_rejects_non_string() -> None:
    with pytest.raises(DomainValidationError, match="must be a string"):
        validate_dns_label(123)  # type: ignore[arg-type]


@pytest.mark.unit
@pytest.mark.parametrize("name", ["ENV_VAR", "_PRIVATE", "A1", "LOG_LEVEL"])
def test_validate_env_var_name_accepts_valid_names(name: str) -> None:
    assert validate_env_var_name(name) == name


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "match"),
    [
        ("", "must not be empty"),
        ("1ABC", "must match"),
        ("MY-VAR", "must match"),
        ("A=B", "must match"),
    ],
)
def test_validate_env_var_name_rejects_invalid_names(name: str, match: str) -> None:
    with pytest.raises(DomainValidationError, match=match):
        validate_env_var_name(name)


@pytest.mark.unit
def test_validate_env_var_name_rejects_non_string() -> None:
    with pytest.raises(DomainValidationError, match="must be a string"):
        validate_env_var_name(None)  # type: ignore[arg-type]


@pytest.mark.unit
@pytest.mark.parametrize(
    "image",
    [
        "alpine",
        "python:3.12-slim",
        "ghcr.io/org/workload-runner:v1.2.3",
        "localhost:5000/team/job:latest",
        "registry.example.com/app@sha256:" + ("a" * 64),
    ],
)
def test_validate_image_reference_accepts_valid_images(image: str) -> None:
    assert validate_image_reference(image) == image


@pytest.mark.unit
@pytest.mark.parametrize(
    ("image", "match"),
    [
        ("", "must not be empty"),
        ("   ", "must not be empty"),
        ("python 3.12", "must not contain whitespace"),
        (":latest", "not a valid OCI/Docker image reference"),
        ("InvalidUpper/Repo:1", "not a valid OCI/Docker image reference"),
    ],
)
def test_validate_image_reference_rejects_invalid_images(image: str, match: str) -> None:
    with pytest.raises(DomainValidationError, match=match):
        validate_image_reference(image)


@pytest.mark.unit
def test_validate_image_reference_rejects_non_string() -> None:
    with pytest.raises(DomainValidationError, match="must be a string"):
        validate_image_reference(42)  # type: ignore[arg-type]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("250m", 250),
        ("0.5", 500),
        (".25", 250),
        ("2", 2000),
    ],
)
def test_parse_cpu_millicores_valid(raw: str, expected: int) -> None:
    assert parse_cpu_millicores(raw) == expected


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw", "match"),
    [
        ("", "must not be empty"),
        ("0", "greater than 0"),
        ("0m", "greater than 0"),
        ("0.0005", "finer than 1m"),
        ("-100m", "invalid cpu quantity"),
        ("2cores", "invalid cpu quantity"),
    ],
)
def test_parse_cpu_millicores_invalid(raw: str, match: str) -> None:
    with pytest.raises(DomainValidationError, match=match):
        parse_cpu_millicores(raw)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1024", 1024),
        ("128Mi", 128 * 1024 * 1024),
        ("2Gi", 2 * 1024**3),
        ("500M", 500 * 1000**2),
        ("1.5Gi", int(1.5 * 1024**3)),
    ],
)
def test_parse_memory_bytes_valid(raw: str, expected: int) -> None:
    assert parse_memory_bytes(raw) == expected


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw", "match"),
    [
        ("", "must not be empty"),
        ("0", "greater than 0"),
        ("0Mi", "greater than 0"),
        ("0.1", "greater than 0 bytes"),
        ("-256Mi", "invalid memory quantity"),
        ("128XB", "invalid memory quantity"),
    ],
)
def test_parse_memory_bytes_invalid(raw: str, match: str) -> None:
    with pytest.raises(DomainValidationError, match=match):
        parse_memory_bytes(raw)


@pytest.mark.unit
def test_validate_resource_bounds() -> None:
    validate_resource_bounds(
        requests_cpu="500m",
        requests_memory="256Mi",
        limits_cpu="1",
        limits_memory="1Gi",
    )

    with pytest.raises(DomainValidationError, match="cpu request"):
        validate_resource_bounds(
            requests_cpu="2",
            requests_memory=None,
            limits_cpu="500m",
            limits_memory=None,
        )

    with pytest.raises(DomainValidationError, match="memory request"):
        validate_resource_bounds(
            requests_cpu=None,
            requests_memory="2Gi",
            limits_cpu=None,
            limits_memory="512Mi",
        )


@pytest.mark.unit
def test_validate_finite_multiplier() -> None:
    assert validate_finite_multiplier(2.5) == 2.5
    with pytest.raises(DomainValidationError, match="finite number"):
        validate_finite_multiplier(float("nan"))
    with pytest.raises(DomainValidationError, match=r"between 1\.0 and 10\.0"):
        validate_finite_multiplier(0.5)


@pytest.mark.unit
def test_validate_stage_references() -> None:
    validate_stage_references(
        [
            _DummyStage("extract", []),
            _DummyStage("transform", ["extract"]),
            _DummyStage("load", ["transform"]),
        ]
    )

    with pytest.raises(DomainValidationError, match="at least one stage"):
        validate_stage_references([])

    with pytest.raises(DomainValidationError, match="duplicate stage name"):
        validate_stage_references([_DummyStage("a", []), _DummyStage("a", [])])

    with pytest.raises(DomainValidationError, match="must not depend on itself"):
        validate_stage_references([_DummyStage("a", ["a"])])

    with pytest.raises(DomainValidationError, match="duplicate dependency"):
        validate_stage_references([_DummyStage("a", []), _DummyStage("b", ["a", "a"])])

    with pytest.raises(DomainValidationError, match="unknown stage"):
        validate_stage_references([_DummyStage("a", ["missing"])])
