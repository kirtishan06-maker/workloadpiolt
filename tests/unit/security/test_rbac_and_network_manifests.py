"""Manifest security validation for M09 RBAC, ServiceAccounts, NetworkPolicy, and Service."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from workloadpilot.kubernetes import audit_rbac_rules

REPO_ROOT = Path(__file__).resolve().parents[3]


def _load_yaml_docs(relative_path: str) -> list[dict[str, Any]]:
    raw = (REPO_ROOT / relative_path).read_text(encoding="utf-8")
    return [doc for doc in yaml.safe_load_all(raw) if isinstance(doc, dict)]


def test_cluster_role_passes_least_privilege_rbac_audit() -> None:
    docs = _load_yaml_docs("config/rbac/role.yaml")
    assert len(docs) == 1
    role = docs[0]
    assert role["kind"] == "ClusterRole"
    audit = audit_rbac_rules(role["rules"])
    assert audit.allowed is True
    assert audit.errors == ()


def test_service_accounts_are_separate_and_job_runner_disables_token_mount() -> None:
    docs = _load_yaml_docs("config/rbac/serviceaccount.yaml")
    by_name = {doc["metadata"]["name"]: doc for doc in docs}
    assert "workloadpilot-operator" in by_name
    assert "workloadpilot-job-runner" in by_name
    assert by_name["workloadpilot-operator"]["automountServiceAccountToken"] is True
    assert by_name["workloadpilot-job-runner"]["automountServiceAccountToken"] is False


def test_network_policy_and_service_restrict_operator_ports() -> None:
    netpols = _load_yaml_docs("config/rbac/networkpolicy.yaml")
    assert len(netpols) == 1
    spec = netpols[0]["spec"]
    assert set(spec["policyTypes"]) == {"Ingress", "Egress"}
    ingress_ports = {p["port"] for rule in spec["ingress"] for p in rule["ports"]}
    assert ingress_ports == {8080, 9090}

    services = _load_yaml_docs("config/operator/service.yaml")
    assert len(services) == 1
    svc_ports = {p["name"]: p["port"] for p in services[0]["spec"]["ports"]}
    assert svc_ports == {"probes": 8080, "metrics": 9090}


def test_operator_deployment_remains_hardened_and_exposes_metrics() -> None:
    docs = _load_yaml_docs("config/operator/deployment.yaml")
    by_kind = {doc["kind"]: doc for doc in docs}
    assert (
        by_kind["Namespace"]["metadata"]["labels"]["pod-security.kubernetes.io/enforce"]
        == "restricted"
    )

    pod_spec = by_kind["Deployment"]["spec"]["template"]["spec"]
    assert pod_spec["securityContext"]["runAsNonRoot"] is True
    container = pod_spec["containers"][0]
    sc = container["securityContext"]
    assert sc["allowPrivilegeEscalation"] is False
    assert sc["readOnlyRootFilesystem"] is True
    assert sc["capabilities"]["drop"] == ["ALL"]
    ports = {p["name"]: p["containerPort"] for p in container["ports"]}
    assert ports == {"probes": 8080, "metrics": 9090}
