"""Authentication and role-based authorization for the WorkloadPilot FastAPI backend."""

from __future__ import annotations

import hmac
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum

from fastapi import Depends, Header, HTTPException, status
from pydantic import BaseModel, ConfigDict, Field


class Role(StrEnum):
    """RBAC roles recognized by the WorkloadPilot API."""

    VIEWER = "viewer"
    OPERATOR = "operator"
    ADMIN = "admin"


class Permission(StrEnum):
    """Fine-grained API permissions mapped to roles."""

    WORKFLOWS_READ = "workflows:read"
    WORKFLOWS_WRITE = "workflows:write"
    WORKFLOWS_CONTROL = "workflows:control"
    WORKFLOWS_DELETE = "workflows:delete"
    OVERVIEW_READ = "overview:read"
    METRICS_READ = "metrics:read"


ROLE_PERMISSIONS: dict[Role, frozenset[Permission]] = {
    Role.VIEWER: frozenset(
        {
            Permission.WORKFLOWS_READ,
            Permission.OVERVIEW_READ,
            Permission.METRICS_READ,
        }
    ),
    Role.OPERATOR: frozenset(
        {
            Permission.WORKFLOWS_READ,
            Permission.WORKFLOWS_WRITE,
            Permission.WORKFLOWS_CONTROL,
            Permission.OVERVIEW_READ,
            Permission.METRICS_READ,
        }
    ),
    Role.ADMIN: frozenset(Permission),
}


class Principal(BaseModel):
    """Authenticated caller identity attached to API requests."""

    model_config = ConfigDict(frozen=True)

    subject: str
    roles: frozenset[Role] = Field(default_factory=frozenset)
    namespaces: frozenset[str] = Field(default_factory=frozenset)

    def has_permission(self, permission: Permission) -> bool:
        return any(permission in ROLE_PERMISSIONS.get(role, frozenset()) for role in self.roles)

    def can_access_namespace(self, namespace: str | None) -> bool:
        if "*" in self.namespaces:
            return True
        if not self.namespaces or namespace is None:
            return False
        return namespace in self.namespaces


@dataclass(frozen=True, slots=True)
class TokenRecord:
    """Configured bearer token identity without exposing raw secrets in logs."""

    token: str = field(repr=False)
    principal: Principal


@dataclass(frozen=True, slots=True)
class AuthConfig:
    """Authentication & authorization configuration for FastAPI dependency injection."""

    enabled: bool = False
    allow_anonymous_read: bool = True
    tokens: tuple[TokenRecord, ...] = ()

    def resolve_bearer_token(self, presented_token: str) -> Principal | None:
        """Resolve a bearer token using constant-time comparison."""
        matched: Principal | None = None
        for record in self.tokens:
            if hmac.compare_digest(presented_token, record.token):
                matched = record.principal
        return matched


def _extract_bearer_token(authorization: str | None) -> str | None:
    if not authorization:
        return None
    parts = authorization.strip().split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    token = parts[1].strip()
    return token or None


def make_auth_dependency(auth_config: AuthConfig) -> Callable[..., Principal]:
    """Create a FastAPI dependency resolving the current caller Principal."""

    def _authenticate(authorization: str | None = Header(default=None)) -> Principal:
        if not auth_config.enabled:
            return Principal(
                subject="local-dev",
                roles=frozenset({Role.ADMIN}),
                namespaces=frozenset({"*"}),
            )

        token = _extract_bearer_token(authorization)
        if token is None:
            if auth_config.allow_anonymous_read:
                return Principal(
                    subject="anonymous",
                    roles=frozenset({Role.VIEWER}),
                    namespaces=frozenset({"*"}),
                )
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing or malformed Bearer authorization header",
                headers={"WWW-Authenticate": "Bearer"},
            )

        principal = auth_config.resolve_bearer_token(token)
        if principal is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return principal

    return _authenticate


def require_permission(
    permission: Permission,
    auth_dependency: Callable[..., Principal],
) -> Callable[..., Principal]:
    """Create a FastAPI dependency enforcing a specific Permission on the caller."""

    def _check(principal: Principal = Depends(auth_dependency)) -> Principal:  # noqa: B008
        if not principal.has_permission(permission):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Missing required permission '{permission.value}'",
            )
        return principal

    return _check


def ensure_namespace_access(principal: Principal, namespace: str | None) -> None:
    """Raise 403 Forbidden if the principal is not authorized for `namespace`."""
    if not principal.can_access_namespace(namespace):
        target = namespace or "*"
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Access denied for namespace '{target}'",
        )


__all__ = [
    "ROLE_PERMISSIONS",
    "AuthConfig",
    "Permission",
    "Principal",
    "Role",
    "TokenRecord",
    "ensure_namespace_access",
    "make_auth_dependency",
    "require_permission",
]
