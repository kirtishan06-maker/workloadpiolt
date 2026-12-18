# WorkloadPilot — API Reference

Base URL (local dev): `http://127.0.0.1:8000` (OpenAPI UI at `/docs`).

## Endpoints

- `GET /healthz` — Liveness probe
- `GET /readyz` — Readiness probe (live Kubernetes API reachability)
- `GET /metrics` — Prometheus metrics exposition
- `GET /api/v1/overview?namespace=` — Aggregate workflow and stage counts
- `GET /api/v1/workflows?namespace=&phase=&search=&page=&page_size=` — Paginated workflow list
- `POST /api/v1/workflows` — Validate, security-audit, and create a `BatchWorkflow` (`201`)
- `GET /api/v1/workflows/{namespace}/{name}` — Workflow detail + DAG levels + conditions
- `DELETE /api/v1/workflows/{namespace}/{name}` — Delete workflow
- `POST /api/v1/workflows/{namespace}/{name}/suspend` — Pause scheduling
- `POST /api/v1/workflows/{namespace}/{name}/resume` — Resume scheduling
- `GET /api/v1/workflows/{namespace}/{name}/dag` — DAG nodes, edges, topological order, execution levels
- `GET /api/v1/workflows/{namespace}/{name}/stages` — Stage specs, statuses, dependencies, attempt durations
- `GET /api/v1/workflows/{namespace}/{name}/stages/{stage_name}` — Single stage detail
- `POST /api/v1/workflows/{namespace}/{name}/stages/{stage_name}/approve` — Approve human gate
- `POST /api/v1/workflows/{namespace}/{name}/stages/{stage_name}/reject` — Reject human gate
- `GET /api/v1/workflows/{namespace}/{name}/attempts?stage_name=&page=&page_size=` — Reconstructed Job/Pod attempts (ownership-verified)
- `GET /api/v1/workflows/{namespace}/{name}/events?page=&page_size=` — Sanitized Kubernetes Events
- `GET /api/v1/workflows/{namespace}/{name}/explanations` — Explainable scheduler decisions
- `GET /api/v1/workflows/{namespace}/{name}/timeline` — Chronological failure replay timeline
