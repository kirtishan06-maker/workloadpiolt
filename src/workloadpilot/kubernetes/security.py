"""Security policy auditing for Kubernetes Jobs, BatchWorkflows, and RBAC rules."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Literal

from kubernetes import client
from pydantic import BaseModel, ConfigDict, Field

from workloadpilot.domain import BatchWorkflow, parse_cpu_millicores, parse_memory_bytes
from workloadpilot.kubernetes.job_builder import JobBuildError
from workloadpilot.observability.logging import is_sensitive_key

_SENSITIVE_RBAC_VERBS: frozenset[str] = frozenset({"*", "bind", "escalate", "impersonate"})
_SENSITIVE_RBAC_RESOURCES: frozenset[str] = frozenset(
    {"*", "secrets", "pods/exec", "pods/attach", "clusterroles", "clusterrolebindings"}
)


class SecurityViolation(BaseModel):
    """Structured finding emitted by a WorkloadPilot security audit."""

    model_config = ConfigDict(frozen=True)

    code: str
    severity: Literal["error", "warning"] = "error"
    field_path: str
    message: str


class SecurityAuditResult(BaseModel):
    """Outcome of auditing a Job, BatchWorkflow, or RBAC policy."""

    model_config = ConfigDict(frozen=True)

    allowed: bool
    violations: tuple[SecurityViolation, ...] = ()

    @property
    def errors(self) -> tuple[SecurityViolation, ...]:
        return tuple(v for v in self.violations if v.severity == "error")

    @property
    def warnings(self) -> tuple[SecurityViolation, ...]:
        return tuple(v for v in self.violations if v.severity == "warning")


class SecurityPolicyError(JobBuildError):
    """Raised when a Kubernetes Job fails mandatory security policy enforcement."""

    def __init__(self, result: SecurityAuditResult) -> None:
        summary = "; ".join(f"[{v.code}] {v.field_path}: {v.message}" for v in result.errors)
        super().__init__(f"Security policy rejected workload: {summary}", code="SECURITY_POLICY")
        self.audit_result = result


class WorkloadSecurityPolicy(BaseModel):
    """Hardened Pod, container, image, and env security policy bounds."""

    model_config = ConfigDict(frozen=True)

    require_non_root: bool = True
    allow_privilege_escalation: bool = False
    allow_privileged: bool = False
    require_read_only_root_filesystem: bool = True
    required_dropped_capabilities: tuple[str, ...] = ("ALL",)
    allowed_seccomp_profiles: tuple[str, ...] = ("RuntimeDefault", "Localhost")
    allow_host_network: bool = False
    allow_host_pid: bool = False
    allow_host_ipc: bool = False
    allow_host_ports: bool = False
    allow_host_path_volumes: bool = False
    require_disabled_sa_token_mount: bool = True
    require_resource_limits: bool = True
    reject_plaintext_secrets: bool = True
    reject_latest_image_tag: bool = False
    allowed_image_registries: tuple[str, ...] = ()
    max_cpu_limit_millicores: int | None = Field(default=None, ge=1)
    max_memory_limit_bytes: int | None = Field(default=None, ge=1)


def _registry_allowed(image: str, allowed_registries: tuple[str, ...]) -> bool:
    if not allowed_registries:
        return True
    first_segment = image.split("/", 1)[0]
    has_registry = "." in first_segment or ":" in first_segment or first_segment == "localhost"
    registry = first_segment if has_registry else "docker.io"
    return any(
        registry == allowed or registry.endswith(f".{allowed}") for allowed in allowed_registries
    )


def _has_latest_tag(image: str) -> bool:
    if "@sha256:" in image:
        return False
    last_segment = image.rsplit("/", 1)[-1]
    if ":" not in last_segment:
        return True
    return last_segment.rsplit(":", 1)[1] == "latest"


def audit_job_security(
    job: client.V1Job,
    *,
    policy: WorkloadSecurityPolicy | None = None,
) -> SecurityAuditResult:
    """Audit a generated or existing Kubernetes V1Job against WorkloadSecurityPolicy."""
    pol = policy if policy is not None else WorkloadSecurityPolicy()
    violations: list[SecurityViolation] = []

    pod_spec = job.spec.template.spec if job.spec and job.spec.template else None
    if pod_spec is None:
        violations.append(
            SecurityViolation(
                code="MISSING_POD_SPEC",
                field_path="spec.template.spec",
                message="Job must define spec.template.spec",
            )
        )
        return SecurityAuditResult(allowed=False, violations=tuple(violations))

    if not pol.allow_host_network and bool(pod_spec.host_network):
        violations.append(
            SecurityViolation(
                code="HOST_NETWORK_FORBIDDEN",
                field_path="spec.template.spec.hostNetwork",
                message="hostNetwork is forbidden by security policy",
            )
        )
    if not pol.allow_host_pid and bool(pod_spec.host_pid):
        violations.append(
            SecurityViolation(
                code="HOST_PID_FORBIDDEN",
                field_path="spec.template.spec.hostPID",
                message="hostPID is forbidden by security policy",
            )
        )
    if not pol.allow_host_ipc and bool(pod_spec.host_ipc):
        violations.append(
            SecurityViolation(
                code="HOST_IPC_FORBIDDEN",
                field_path="spec.template.spec.hostIPC",
                message="hostIPC is forbidden by security policy",
            )
        )
    if (
        pol.require_disabled_sa_token_mount
        and pod_spec.automount_service_account_token is not False
    ):
        violations.append(
            SecurityViolation(
                code="SA_TOKEN_AUTOMOUNT_ENABLED",
                field_path="spec.template.spec.automountServiceAccountToken",
                message="automountServiceAccountToken must be explicitly false for workload Pods",
            )
        )

    if not pol.allow_host_path_volumes:
        for idx, vol in enumerate(pod_spec.volumes or []):
            if vol.host_path is not None:
                violations.append(
                    SecurityViolation(
                        code="HOST_PATH_FORBIDDEN",
                        field_path=f"spec.template.spec.volumes[{idx}].hostPath",
                        message=f"hostPath volume '{vol.name}' is forbidden by security policy",
                    )
                )

    pod_sc = pod_spec.security_context
    pod_non_root = bool(pod_sc and pod_sc.run_as_non_root is True)
    pod_seccomp = pod_sc.seccomp_profile.type if pod_sc and pod_sc.seccomp_profile else None

    if pol.require_non_root and not pod_non_root:
        violations.append(
            SecurityViolation(
                code="POD_NON_ROOT_REQUIRED",
                field_path="spec.template.spec.securityContext.runAsNonRoot",
                message="Pod securityContext.runAsNonRoot must be true",
            )
        )
    if pod_sc and pod_sc.run_as_user == 0:
        violations.append(
            SecurityViolation(
                code="ROOT_USER_FORBIDDEN",
                field_path="spec.template.spec.securityContext.runAsUser",
                message="Pod must not run as UID 0 (root)",
            )
        )
    if pol.allowed_seccomp_profiles and pod_seccomp not in pol.allowed_seccomp_profiles:
        violations.append(
            SecurityViolation(
                code="SECCOMP_PROFILE_INVALID",
                field_path="spec.template.spec.securityContext.seccompProfile.type",
                message=(
                    f"seccompProfile '{pod_seccomp}' must be one of "
                    f"{list(pol.allowed_seccomp_profiles)}"
                ),
            )
        )

    containers = list(pod_spec.containers or [])
    if not containers:
        violations.append(
            SecurityViolation(
                code="MISSING_CONTAINERS",
                field_path="spec.template.spec.containers",
                message="Pod spec must contain at least one container",
            )
        )

    for idx, container in enumerate(containers):
        prefix = f"spec.template.spec.containers[{idx}]"
        c_sc = container.security_context
        if not pol.allow_privileged and c_sc and c_sc.privileged is True:
            violations.append(
                SecurityViolation(
                    code="PRIVILEGED_CONTAINER_FORBIDDEN",
                    field_path=f"{prefix}.securityContext.privileged",
                    message=f"Container '{container.name}' must not be privileged",
                )
            )
        if not pol.allow_privilege_escalation and (
            c_sc is None or c_sc.allow_privilege_escalation is not False
        ):
            violations.append(
                SecurityViolation(
                    code="PRIVILEGE_ESCALATION_ALLOWED",
                    field_path=f"{prefix}.securityContext.allowPrivilegeEscalation",
                    message=f"Container '{container.name}' must set allowPrivilegeEscalation=false",
                )
            )
        if pol.require_non_root and c_sc and c_sc.run_as_user == 0:
            violations.append(
                SecurityViolation(
                    code="CONTAINER_ROOT_USER_FORBIDDEN",
                    field_path=f"{prefix}.securityContext.runAsUser",
                    message=f"Container '{container.name}' must not run as UID 0",
                )
            )
        if pol.require_read_only_root_filesystem and (
            c_sc is None or c_sc.read_only_root_filesystem is not True
        ):
            violations.append(
                SecurityViolation(
                    code="WRITABLE_ROOT_FS",
                    field_path=f"{prefix}.securityContext.readOnlyRootFilesystem",
                    message=f"Container '{container.name}' must set readOnlyRootFilesystem=true",
                )
            )

        dropped = {
            str(cap).upper()
            for cap in (
                c_sc.capabilities.drop
                if c_sc and c_sc.capabilities and c_sc.capabilities.drop
                else []
            )
        }
        for req_cap in pol.required_dropped_capabilities:
            if req_cap.upper() not in dropped:
                violations.append(
                    SecurityViolation(
                        code="MISSING_DROPPED_CAPABILITY",
                        field_path=f"{prefix}.securityContext.capabilities.drop",
                        message=f"Container '{container.name}' must drop capability '{req_cap}'",
                    )
                )

        if not pol.allow_host_ports:
            for p_idx, port in enumerate(container.ports or []):
                if port.host_port:
                    violations.append(
                        SecurityViolation(
                            code="HOST_PORT_FORBIDDEN",
                            field_path=f"{prefix}.ports[{p_idx}].hostPort",
                            message=f"Container '{container.name}' must not bind hostPort",
                        )
                    )

        if pol.reject_plaintext_secrets:
            for e_idx, env_var in enumerate(container.env or []):
                if (
                    env_var.value is not None
                    and env_var.value_from is None
                    and is_sensitive_key(env_var.name)
                ):
                    violations.append(
                        SecurityViolation(
                            code="PLAINTEXT_SECRET_ENV",
                            field_path=f"{prefix}.env[{e_idx}].value",
                            message=(
                                f"Sensitive env var '{env_var.name}' must use valueFrom "
                                f"instead of a plaintext value"
                            ),
                        )
                    )

        limits = dict(container.resources.limits or {}) if container.resources else {}
        if pol.require_resource_limits and ("cpu" not in limits or "memory" not in limits):
            violations.append(
                SecurityViolation(
                    code="MISSING_RESOURCE_LIMITS",
                    field_path=f"{prefix}.resources.limits",
                    message=f"Container '{container.name}' must declare cpu and memory limits",
                )
            )
        if (
            pol.max_cpu_limit_millicores is not None
            and "cpu" in limits
            and parse_cpu_millicores(str(limits["cpu"])) > pol.max_cpu_limit_millicores
        ):
            violations.append(
                SecurityViolation(
                    code="CPU_LIMIT_EXCEEDED",
                    field_path=f"{prefix}.resources.limits.cpu",
                    message=(
                        f"Container '{container.name}' CPU limit exceeds policy cap "
                        f"({pol.max_cpu_limit_millicores}m)"
                    ),
                )
            )
        if (
            pol.max_memory_limit_bytes is not None
            and "memory" in limits
            and parse_memory_bytes(str(limits["memory"])) > pol.max_memory_limit_bytes
        ):
            violations.append(
                SecurityViolation(
                    code="MEMORY_LIMIT_EXCEEDED",
                    field_path=f"{prefix}.resources.limits.memory",
                    message=(
                        f"Container '{container.name}' memory limit exceeds policy cap "
                        f"({pol.max_memory_limit_bytes} bytes)"
                    ),
                )
            )

        image = container.image or ""
        if image and not _registry_allowed(image, pol.allowed_image_registries):
            violations.append(
                SecurityViolation(
                    code="DISALLOWED_IMAGE_REGISTRY",
                    field_path=f"{prefix}.image",
                    message=f"Image '{image}' is not from an allowed registry",
                )
            )
        if image and _has_latest_tag(image):
            violations.append(
                SecurityViolation(
                    code="LATEST_IMAGE_TAG",
                    severity="error" if pol.reject_latest_image_tag else "warning",
                    field_path=f"{prefix}.image",
                    message=f"Image '{image}' uses implicit or ':latest' tag; pin a version/digest",
                )
            )

    allowed = not any(v.severity == "error" for v in violations)
    return SecurityAuditResult(allowed=allowed, violations=tuple(violations))


def assert_job_secure(
    job: client.V1Job,
    *,
    policy: WorkloadSecurityPolicy | None = None,
) -> SecurityAuditResult:
    """Audit a V1Job and raise SecurityPolicyError if any error violation is found."""
    result = audit_job_security(job, policy=policy)
    if not result.allowed:
        raise SecurityPolicyError(result)
    return result


def audit_workflow_security(
    workflow: BatchWorkflow,
    *,
    policy: WorkloadSecurityPolicy | None = None,
) -> SecurityAuditResult:
    """Audit a BatchWorkflow spec before Job construction."""
    pol = policy if policy is not None else WorkloadSecurityPolicy()
    violations: list[SecurityViolation] = []

    for idx, stage in enumerate(workflow.spec.stages):
        prefix = f"spec.stages[{idx}]"
        if not _registry_allowed(stage.image, pol.allowed_image_registries):
            violations.append(
                SecurityViolation(
                    code="DISALLOWED_IMAGE_REGISTRY",
                    field_path=f"{prefix}.image",
                    message=f"Stage '{stage.name}' image '{stage.image}' registry is not allowed",
                )
            )
        if _has_latest_tag(stage.image):
            violations.append(
                SecurityViolation(
                    code="LATEST_IMAGE_TAG",
                    severity="error" if pol.reject_latest_image_tag else "warning",
                    field_path=f"{prefix}.image",
                    message=f"Stage '{stage.name}' image uses implicit or ':latest' tag",
                )
            )
        if pol.reject_plaintext_secrets:
            for e_idx, env_var in enumerate(stage.env):
                if env_var.value is not None and is_sensitive_key(env_var.name):
                    violations.append(
                        SecurityViolation(
                            code="PLAINTEXT_SECRET_ENV",
                            field_path=f"{prefix}.env[{e_idx}].value",
                            message=(
                                f"Stage '{stage.name}' sensitive env var '{env_var.name}' "
                                f"must not contain a plaintext value"
                            ),
                        )
                    )
        if (
            pol.max_cpu_limit_millicores is not None
            and stage.resources is not None
            and stage.resources.limits is not None
            and stage.resources.limits.cpu is not None
            and parse_cpu_millicores(stage.resources.limits.cpu) > pol.max_cpu_limit_millicores
        ):
            violations.append(
                SecurityViolation(
                    code="CPU_LIMIT_EXCEEDED",
                    field_path=f"{prefix}.resources.limits.cpu",
                    message=f"Stage '{stage.name}' CPU limit exceeds policy cap",
                )
            )
        if (
            pol.max_memory_limit_bytes is not None
            and stage.resources is not None
            and stage.resources.limits is not None
            and stage.resources.limits.memory is not None
            and parse_memory_bytes(stage.resources.limits.memory) > pol.max_memory_limit_bytes
        ):
            violations.append(
                SecurityViolation(
                    code="MEMORY_LIMIT_EXCEEDED",
                    field_path=f"{prefix}.resources.limits.memory",
                    message=f"Stage '{stage.name}' memory limit exceeds policy cap",
                )
            )

    allowed = not any(v.severity == "error" for v in violations)
    return SecurityAuditResult(allowed=allowed, violations=tuple(violations))


def audit_rbac_rules(rules: Sequence[Mapping[str, Any]]) -> SecurityAuditResult:
    """Audit Kubernetes RBAC PolicyRules for wildcard, secret, or privilege-escalation grants."""
    violations: list[SecurityViolation] = []

    for idx, rule in enumerate(rules):
        prefix = f"rules[{idx}]"
        api_groups = [str(g) for g in (rule.get("apiGroups") or [])]
        resources = [str(r) for r in (rule.get("resources") or [])]
        verbs = [str(v) for v in (rule.get("verbs") or [])]

        if "*" in api_groups:
            violations.append(
                SecurityViolation(
                    code="RBAC_WILDCARD_APIGROUP",
                    field_path=f"{prefix}.apiGroups",
                    message="RBAC rule must not grant wildcard '*' apiGroup access",
                )
            )
        for res in resources:
            if res in _SENSITIVE_RBAC_RESOURCES:
                violations.append(
                    SecurityViolation(
                        code="RBAC_SENSITIVE_RESOURCE",
                        field_path=f"{prefix}.resources",
                        message=f"RBAC rule grants overly broad access to resource '{res}'",
                    )
                )
        for verb in verbs:
            if verb in _SENSITIVE_RBAC_VERBS:
                violations.append(
                    SecurityViolation(
                        code="RBAC_SENSITIVE_VERB",
                        field_path=f"{prefix}.verbs",
                        message=f"RBAC rule grants overly broad verb '{verb}'",
                    )
                )

    allowed = not any(v.severity == "error" for v in violations)
    return SecurityAuditResult(allowed=allowed, violations=tuple(violations))


__all__ = [
    "SecurityAuditResult",
    "SecurityPolicyError",
    "SecurityViolation",
    "WorkloadSecurityPolicy",
    "assert_job_secure",
    "audit_job_security",
    "audit_rbac_rules",
    "audit_workflow_security",
]
