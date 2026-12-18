# WorkloadPilot M10 — FastAPI Backend

## Overview

M10 implements the modular Python FastAPI backend that reads and mutates live Kubernetes state (`BatchWorkflow` CRs, `V1Job`s, `V1Pod`s, and `Event`s) directly via the existing `OfficialKubernetesAdapter`, reusing M03–M09 domain validation, DAG engine, state machine, observers, security auditing, secret redaction, and Prometheus metrics.

## Architecture Decisions — PostgreSQL & Redis

Per the **WorkloadPilot Python-First Master Blueprint** (Section 3 & Section 5):
- *"Do not add unnecessary technologies such as Kafka, Redis or microservices without an approved architectural requirement."*
- *"Ensure API reads actual Kubernetes state."*
- `pyproject.toml` does not include SQLAlchemy, PostgreSQL drivers, or Redis.

Accordingly, M10 intentionally uses **Kubernetes as the single source of truth** rather than introducing shadow PostgreSQL tables, SQLAlchemy models, Alembic migrations, or Redis caches.

## Package Structure

- `src/workloadpilot/api/schemas.py` — Strict Pydantic v2 request/response schemas and `ErrorResponse` envelope
- `src/workloadpilot/api/authz.py` — Bearer token auth (`hmac.compare_digest`), RBAC roles (`viewer`, `operator`, `admin`), fine-grained permissions, and namespace isolation
- `src/workloadpilot/api/services.py` — `WorkflowApiService` bridging REST operations to `WorkflowControlClientPort`, M03/M04 `validate_workflow` & `WorkflowDAG`, M05 duration helpers, M06 observers, and M09 `audit_workflow_security`
- `src/workloadpilot/api/routes.py` — OpenAPI-documented REST routes with pagination, filtering, and lifecycle actions
- `src/workloadpilot/api/main.py` — `create_app()` factory, CORS, `X-Request-ID` structured logging middleware, Prometheus API request metrics, consistent exception handlers, and `main()` uvicorn entrypoint
- `src/workloadpilot/kubernetes/client.py` — Extended with `WorkflowControlClientPort` and `create_workflow()`, `delete_workflow()`, `patch_workflow_spec()`, and `list_workflow_events()` on `OfficialKubernetesAdapter`

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/healthz` | Liveness probe |
| `GET` | `/readyz` | Readiness probe checking live Kubernetes API reachability |
| `GET` | `/metrics` | Prometheus metrics exposition |
| `GET` | `/api/v1/overview` | Aggregate workflow/stage counts |
| `GET` | `/api/v1/workflows` | Paginated listing with `namespace`, `phase`, `search` filters |
| `POST` | `/api/v1/workflows` | Validate, security-audit, and create `BatchWorkflow` (`201`) |
| `GET` | `/api/v1/workflows/{namespace}/{name}` | Full workflow detail, status, conditions, DAG levels |
| `DELETE` | `/api/v1/workflows/{namespace}/{name}` | Delete `BatchWorkflow` |
| `POST` | `/api/v1/workflows/{namespace}/{name}/suspend` | Patch `spec.suspend=true` |
| `POST` | `/api/v1/workflows/{namespace}/{name}/resume` | Patch `spec.suspend=false` |
| `GET` | `/api/v1/workflows/{namespace}/{name}/dag` | DAG nodes, edges, topological order, levels |
| `GET` | `/api/v1/workflows/{namespace}/{name}/stages` | All stage specs, statuses, dependencies, durations |
| `GET` | `/api/v1/workflows/{namespace}/{name}/stages/{stage_name}` | Single stage detail |
| `GET` | `/api/v1/workflows/{namespace}/{name}/attempts` | Paginated attempt history from real Jobs/Pods |
| `GET` | `/api/v1/workflows/{namespace}/{name}/events` | Paginated, sanitized Kubernetes Events |

## Verification Prerequisites

Per request, tests, lint, formatting, mypy, and Git operations were **not** executed. Run manually:

```powershell
.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check .
.\.venv\Scripts\mypy.exe src tests
```
