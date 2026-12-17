"""Unit tests for Kubernetes resource naming rules and exact resource normalization."""

import pytest

from workloadpilot.domain.models import ResourceQuantities, ResourceRequirements
from workloadpilot.domain.validation import (
    DomainValidationError,
    NormalizedResourceQuantities,
    NormalizedResources,
    format_job_name,
    normalize_stage_resources,
    parse_cpu_millicores,
    parse_memory_bytes,
    validate_dns_subdomain,
    validate_job_name,
    validate_k8s_annotation_key,
    validate_k8s_label_key,
    validate_k8s_label_value,
)


@pytest.mark.unit
def test_dns_subdomain_allows_up_to_253_chars() -> None:
    prefix_120 = ("a" * 60) + "." + ("b" * 59)
    assert validate_dns_subdomain(prefix_120) == prefix_120
    assert validate_dns_subdomain("workflows.workloadpilot.dev") == "workflows.workloadpilot.dev"

    too_long = ".".join(["a" * 63] * 4) + ".bb"  # > 253 chars
    with pytest.raises(DomainValidationError, match="exceeds 253"):
        validate_dns_subdomain(too_long)

    with pytest.raises(DomainValidationError, match="DNS-1123 subdomain"):
        validate_dns_subdomain("Bad.Domain")


@pytest.mark.unit
def test_k8s_label_and_annotation_keys_and_values() -> None:
    long_prefix = ("sub." * 20) + "example.com"  # > 63 chars, <= 253 chars
    assert len(long_prefix) > 63
    assert validate_k8s_label_key(f"{long_prefix}/team_1.a") == f"{long_prefix}/team_1.a"
    assert validate_k8s_annotation_key(f"{long_prefix}/owner") == f"{long_prefix}/owner"
    assert validate_k8s_label_key("tier") == "tier"

    assert validate_k8s_label_value("") == ""
    assert validate_k8s_label_value("v1.2_beta-3") == "v1.2_beta-3"

    for bad_key in ["", "a/b/c", "/name", "prefix/", "bad prefix/key", "-bad", "x" * 64]:
        with pytest.raises(DomainValidationError):
            validate_k8s_label_key(bad_key)

    for bad_val in ["-start", "end_", "has space", "v" * 64]:
        with pytest.raises(DomainValidationError):
            validate_k8s_label_value(bad_val)


@pytest.mark.unit
def test_job_name_formatting_includes_attempt_suffix_and_enforces_63_chars() -> None:
    assert format_job_name("wf-1", "extract", 1) == "wf-1-extract-1"

    # Exactly 63 chars: 30 + 1 + 29 + 1 + 2 (attempt 10) = 63
    wf_30 = "w" * 30
    stage_29 = "s" * 29
    exact = format_job_name(wf_30, stage_29, 10)
    assert len(exact) == 63

    # 64 chars with 2-digit attempt suffix (attempt=10) must fail
    with pytest.raises(DomainValidationError) as exc_info:
        format_job_name(wf_30, "s" * 30, 10)
    assert exc_info.value.code == "JOB_NAME_TOO_LONG"

    with pytest.raises(DomainValidationError, match="attempt must be >= 1"):
        format_job_name("wf", "stage", 0)

    with pytest.raises(DomainValidationError, match="must match Kubernetes DNS-1123"):
        validate_job_name("Bad_Job-1")


@pytest.mark.unit
def test_exact_resource_normalization_without_float_precision_errors() -> None:
    # Classic float binary representation edge cases (0.1, 0.2, 0.3, 0.15)
    assert parse_cpu_millicores("0.1") == 100
    assert parse_cpu_millicores("0.2") == 200
    assert parse_cpu_millicores("0.3") == 300
    assert parse_cpu_millicores("0.15") == 150
    assert parse_cpu_millicores("1.250") == 1250
    assert parse_memory_bytes("1.25Gi") == 1342177280

    # Reject fractional bytes and negative quantities
    with pytest.raises(DomainValidationError, match="exact integer number of bytes"):
        parse_memory_bytes("100.5")
    with pytest.raises(DomainValidationError, match="invalid cpu quantity"):
        parse_cpu_millicores("-100m")
    with pytest.raises(DomainValidationError, match="invalid memory quantity"):
        parse_memory_bytes("-64Mi")

    assert normalize_stage_resources(None) is None

    reqs = ResourceRequirements(
        requests=ResourceQuantities(cpu="0.3", memory="256Mi"),
        limits=ResourceQuantities(cpu="1500m", memory="1.5Gi"),
    )
    normalized = normalize_stage_resources(reqs)
    assert normalized == NormalizedResources(
        requests=NormalizedResourceQuantities(
            cpu_millicores=300,
            memory_bytes=256 * 1024 * 1024,
        ),
        limits=NormalizedResourceQuantities(
            cpu_millicores=1500,
            memory_bytes=1610612736,
        ),
    )
