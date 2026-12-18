# WorkloadPilot

A Python-first, Kubernetes-native batch workflow orchestration platform.

**Define once. Execute reliably. Understand every scheduling and recovery decision.**

WorkloadPilot lets users define multi-stage batch workflows as Kubernetes custom resources. A Python-based operator validates workflows, evaluates dependencies, schedules Kubernetes Jobs, tracks execution, and manages retries and recovery.

## Current Milestone Status

### Completed and merged

| Milestone | Description | Main commit |
|---|---|---|
| M00 | Repository Audit | `2c7648c` |
| M01 | Python Foundation | `5955759` |
| M02 | CRD & Schema | `27021c5` |
| M03 | Domain Validation | `51307fc` |
| M04 | DAG Engine | `ac85c10` |
| M05 | State Machine & Retry | `b09f501` |
| M06 | Kubernetes Adapter & Job Builder | `040f32d` |
| M07 | Kopf Operator | `320269a` |
| M08 | Reliability & Recovery | `3415edf` |
| M09 | Security & Observability | `dc5944c` |

### Implemented locally; pending final review and commit

| Milestone | Description |
|---|---|
| M10 | FastAPI Backend |
| M11 | React Dashboard |
| M12 | Release Engineering |
| M13 | Explainable Scheduling, Resource Admission & Approval |

**Verification status:** Backend checks have passed locally: 311 tests passed, Ruff checks and formatting passed, and mypy reported no issues across 78 source files. Frontend type checking, tests and production build also passed. Helm rendering and live Kubernetes deployment have not yet been verified.

See [docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md) for detailed progress.

## Core Capabilities

- Declarative workflows using a Kubernetes `BatchWorkflow` custom resource.
- DAG-based dependency management and execution ordering.
- Workflow and stage state machines.
- Retry policies with bounded backoff and failure handling.
- Kubernetes Job construction and execution observation.
- Kopf-based Kubernetes operator.
- Recovery and reconciliation of workflow execution.
- Security-conscious workload configuration and structured observability.
- FastAPI endpoints for workflow management and inspection.
- React dashboard for workflow monitoring and visualization.
- Explainable scheduling decisions and resource-aware admission.
- Human approval and rejection workflows.

## Architecture

```text
                 User / Dashboard
                        |
                        v
                  FastAPI Backend
                        |
                        v
              BatchWorkflow CRD
                        |
                        v
                Python Kopf Operator
                        |
          +-------------+-------------+
          |             |             |
          v             v             v
       Validate       Build DAG     Admission
          |             |             |
          +-------------+-------------+
                        |
                        v
                Scheduling Engine
                        |
                        v
                Kubernetes Jobs
                        |
                        v
              Execution Observation
                        |
                        v
              Status / Recovery /
              Timeline / Explanation
```

The domain layer is designed to remain independent of Kubernetes and API infrastructure. Kubernetes integration is handled through an adapter.

## Technology Stack

| Layer | Technologies |
|---|---|
| Language | Python |
| Domain models | Pydantic |
| Workflow orchestration | Kubernetes CRDs, Kopf |
| Kubernetes integration | Kubernetes Python client |
| Backend | FastAPI |
| Frontend | React, TypeScript, Vite |
| Dashboard | React Flow, Recharts, TanStack Query |
| Testing | pytest, Vitest |
| Quality | Ruff, mypy |
| Packaging | Docker |
| Deployment | Helm, Kustomize |
| CI/CD | GitHub Actions |

## Repository Layout

```text
config/
  crd/                  # BatchWorkflow CRD
  operator/             # Operator deployment and service
  rbac/                 # Kubernetes RBAC and service accounts

deploy/
  helm/
    workloadpilot/      # Helm chart
  kustomize/
    base/               # Kustomize deployment configuration

examples/               # Example workflow manifests

src/workloadpilot/
  api/                  # FastAPI backend
  domain/               # DAG, models, validation, policies,
                        # state machine, retry, admission, decisions
  kubernetes/           # Kubernetes adapter, Job builder,
                        # observers and status conversion
  operator/             # Kopf operator and settings
  observability/        # Logging and metrics
  config.py             # Application settings

tests/
  unit/                 # Unit and API tests

web/
  src/                  # React and TypeScript dashboard

docs/                   # Architecture, security, API and milestone docs

.github/
  workflows/            # CI/CD pipelines

Dockerfile.api
Dockerfile.operator
```

## Local Development Setup

Requires a compatible Python version (3.12–3.14).

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

To install the pinned dependencies:

```powershell
pip install -r requirements.lock
pip install -e . --no-deps
```

## Backend Verification

```powershell
pytest --cov=workloadpilot --cov-report=term-missing
ruff check .
ruff format --check .
mypy src tests
```

## Frontend Verification

```powershell
cd web
npm install
npm run typecheck
npm test
npm run build
```

## Validate a Workflow Locally

```powershell
python -c "from pathlib import Path; from workloadpilot.domain import BatchWorkflow, WorkflowDAG, validate_workflow_yaml; raw = Path('examples/parallel-workflow.yaml').read_text(); result = validate_workflow_yaml(raw); dag = WorkflowDAG.from_workflow(BatchWorkflow.from_yaml(raw)); print('valid:', result.valid, 'levels:', dag.execution_levels())"
```

## Configuration

WorkloadPilot uses Pydantic Settings.

| Prefix | Purpose |
|---|---|
| `WORKLOADPILOT_` | General application configuration |
| `WORKLOADPILOT_OPERATOR_` | Operator settings |
| `WORKLOADPILOT_API_` | API settings |
| `WORKLOADPILOT_OBS_` | Logging and metrics |

Examples:

```powershell
$env:WORKLOADPILOT_ENVIRONMENT = "production"
$env:WORKLOADPILOT_IN_CLUSTER = "true"
$env:WORKLOADPILOT_OPERATOR_LEADER_ELECTION_ENABLED = "false"
$env:WORKLOADPILOT_API_CORS_ORIGINS = '["http://localhost:5173"]'
```

Nested settings can also be overridden using `__`, for example:

```text
WORKLOADPILOT_OPERATOR__RECONCILE_INTERVAL_SECONDS
```

## Documentation

- [Implementation Status](docs/IMPLEMENTATION_STATUS.md)
- [Architecture](docs/ARCHITECTURE.md)
- [API Reference](docs/API.md)
- [Security](docs/SECURITY.md)
- [Demo Script](docs/DEMO_SCRIPT.md)
- [M02: CRD & Schema](docs/M02-CRD-SCHEMA.md)
- [M03: Domain Validation](docs/M03-DOMAIN-VALIDATION.md)
- [M04: DAG Engine](docs/M04-DAG-ENGINE.md)
- [M05: State Machine & Retry](docs/M05-STATE-MACHINE-RETRY.md)
- [M06: Kubernetes Adapter](docs/M06-KUBERNETES-ADAPTER.md)
- [M08: Reliability & Recovery](docs/M08-RELIABILITY-RECOVERY.md)
- [M09: Security & Observability](docs/M09-SECURITY-OBSERVABILITY.md)
- [M10: FastAPI Backend](docs/M10-FASTAPI-BACKEND.md)

## Engineering Principles

- Deterministic workflow scheduling.
- Explicit state transitions and failure policies.
- Separation of domain logic from infrastructure.
- Least-privilege Kubernetes permissions.
- Secure workload defaults.
- Observable execution and explainable decisions.
- Reliable reconciliation and recovery.
- Automated testing and quality checks.

## Project Status

WorkloadPilot is being developed incrementally through milestone-based implementation and verification. Local implementation, automated tests, and successful builds do not by themselves establish production readiness. Full Kubernetes deployment, Helm rendering, and operational validation remain necessary before production use.