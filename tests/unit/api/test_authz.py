"""Unit tests for M10 FastAPI authentication, RBAC permissions, and namespace isolation."""

from __future__ import annotations

from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from workloadpilot.api.authz import (
    AuthConfig,
    Permission,
    Principal,
    Role,
    TokenRecord,
    ensure_namespace_access,
    make_auth_dependency,
    require_permission,
)


def _make_auth_test_app(auth_config: AuthConfig) -> FastAPI:
    app = FastAPI()
    auth_dep = make_auth_dependency(auth_config)
    read_wf = require_permission(Permission.WORKFLOWS_READ, auth_dep)
    delete_wf = require_permission(Permission.WORKFLOWS_DELETE, auth_dep)

    @app.get("/wf/{namespace}")
    def read_ns(
        namespace: str,
        principal: Principal = Depends(read_wf),  # noqa: B008
    ) -> dict[str, str]:
        ensure_namespace_access(principal, namespace)
        return {"subject": principal.subject, "namespace": namespace}

    @app.delete("/wf/{namespace}")
    def delete_ns(
        namespace: str,
        principal: Principal = Depends(delete_wf),  # noqa: B008
    ) -> dict[str, str]:
        ensure_namespace_access(principal, namespace)
        return {"deleted": namespace}

    return app


def test_auth_disabled_allows_local_admin() -> None:
    client = TestClient(_make_auth_test_app(AuthConfig(enabled=False)))
    resp = client.delete("/wf/team-a")
    assert resp.status_code == 200
    assert resp.json() == {"deleted": "team-a"}


def test_auth_enabled_enforces_401_403_and_namespace_scope() -> None:
    cfg = AuthConfig(
        enabled=True,
        allow_anonymous_read=False,
        tokens=(
            TokenRecord(
                token="viewer-token",
                principal=Principal(
                    subject="alice",
                    roles=frozenset({Role.VIEWER}),
                    namespaces=frozenset({"team-a"}),
                ),
            ),
            TokenRecord(
                token="admin-token",
                principal=Principal(
                    subject="bob",
                    roles=frozenset({Role.ADMIN}),
                    namespaces=frozenset({"*"}),
                ),
            ),
        ),
    )
    client = TestClient(_make_auth_test_app(cfg))

    # Missing token -> 401
    unauth = client.get("/wf/team-a")
    assert unauth.status_code == 401
    assert unauth.headers["www-authenticate"] == "Bearer"

    # Invalid token -> 401
    bad_tok = client.get("/wf/team-a", headers={"Authorization": "Bearer wrong"})
    assert bad_tok.status_code == 401

    # Allowed namespace read -> 200
    ok_read = client.get("/wf/team-a", headers={"Authorization": "Bearer viewer-token"})
    assert ok_read.status_code == 200
    assert ok_read.json()["subject"] == "alice"

    # Disallowed namespace read -> 403
    wrong_ns = client.get("/wf/team-b", headers={"Authorization": "Bearer viewer-token"})
    assert wrong_ns.status_code == 403

    # Viewer cannot delete -> 403
    denied_del = client.delete("/wf/team-a", headers={"Authorization": "Bearer viewer-token"})
    assert denied_del.status_code == 403

    # Admin can delete across namespaces -> 200
    ok_del = client.delete("/wf/team-b", headers={"Authorization": "Bearer admin-token"})
    assert ok_del.status_code == 200
