# WorkloadPilot

A Python-first, Kubernetes-native batch workflow orchestration platform.

> **Define once. Execute reliably. Understand every scheduling and recovery decision.**

## Current Milestone Status

- **M0 — Repository Audit:** Implemented (`main` @ `2c7648c`)
- **M1 — Python Foundation:** Implemented (`main` @ `19e188f`)
- **M2 — CRD & Schema:** Implemented (`main` @ `27021c5`)
- **M3 — Domain Validation:** Implemented (`main` @ `51307fc`)
- **M4 — DAG Engine:** Implemented (`main` @ `ac85c10`)
- **M5 — State Machine & Retry:** Implemented (`main` @ `b09f501`)
- **M6 — Kubernetes Adapter & Job Builder:** Implemented on `milestone/m06-kubernetes-adapter`
- **Next:** M7 — Kopf Operator

See [docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md), [docs/M02-CRD-SCHEMA.md](docs/M02-CRD-SCHEMA.md), [docs/M03-DOMAIN-VALIDATION.md](docs/M03-DOMAIN-VALIDATION.md), [docs/M04-DAG-ENGINE.md](docs/M04-DAG-ENGINE.md), [docs/M05-STATE-MACHINE-RETRY.md](docs/M05-STATE-MACHINE-RETRY.md), and [docs/M06-KUBERNETES-ADAPTER.md](docs/M06-KUBERNETES-ADAPTER.md) for details.

## Package & Repository Layout

```text
config/crd/batchworkflows.yaml   # Kubernetes BatchWorkflow v1alpha1 CRD
examples/                        # Reference BatchWorkflow YAML manifests
src/workloadpilot/
├── __init__.py
├── config.py                    # Pydantic v2 typed application settings
├── py.typed                     # PEP 561 typed package marker
├── domain/
│   ├── dag.py                   # Pure-Python O(V+E) WorkflowDAG, Kahn sort, cycles, readiness
│   ├── enums.py                 # WorkflowPhase, StagePhase, FailurePolicy, PullPolicy
│   ├── models.py                # BatchWorkflow Pydantic v2 domain models
│   ├── policies.py              # Explicit policy inheritance & bounded defaults
│   ├── retry_policy.py          # Retry eligibility, bounded backoff, jitter, & UTC deadlines
│   ├── state_machine.py         # Workflow/stage transition tables & failure policies
│   ├── validation.py            # Hardened YAML, K8s naming, & Decimal resource normalization
│   └── validator.py             # Multi-issue structured workflow validator
├── operator/
│   └── settings.py              # Kopf operator settings
├── kubernetes/
│   ├── client.py                # KubernetesClientPort, OfficialKubernetesAdapter, error mapping
│   ├── job_builder.py           # Deterministic security-hardened V1Job builder & validator
│   ├── observers.py             # V1Job and V1Pod termination observers
│   └── status.py                # CR status subresource & Job observation converters
├── api/                         # FastAPI backend (M10)
└── observability/
    └── logging.py               # Structured JSON/console logging with secret redaction
```

## Local Development Setup

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

To reproduce exact pinned dependency versions from the lockfile:

```powershell
pip install -r requirements.lock
pip install -e . --no-deps
```

## Verification Commands

```powershell
pytest --cov=workloadpilot --cov-report=term-missing
ruff check .
ruff format --check .
mypy src tests
```

## Validating a BatchWorkflow Manifest & Inspecting Its DAG Locally

```powershell
python -c "from pathlib import Path; from workloadpilot.domain import BatchWorkflow, WorkflowDAG, validate_workflow_yaml; raw = Path('examples/parallel-workflow.yaml').read_text(); res = validate_workflow_yaml(raw); dag = WorkflowDAG.from_workflow(BatchWorkflow.from_yaml(raw)); print('valid:', res.valid, 'levels:', dag.execution_levels)"
```

## Configuration Environment Variables

Settings use `pydantic-settings` with the following prefixes:

- `WORKLOADPILOT_`: `ENVIRONMENT`, `IN_CLUSTER`, `KUBECONFIG_PATH` (nested overrides supported via `__`, e.g. `WORKLOADPILOT_OPERATOR__RECONCILE_INTERVAL_SECONDS`)
- `WORKLOADPILOT_OPERATOR_`: `NAMESPACE`, `MAX_CONCURRENT_WORKFLOWS`, `MAX_CONCURRENT_STAGES_PER_WORKFLOW`, `RECONCILE_INTERVAL_SECONDS`, `JOB_TTL_SECONDS_AFTER_FINISHED`, `LEADER_ELECTION_ENABLED`
- `WORKLOADPILOT_API_`: `HOST`, `PORT`, `CORS_ORIGINS`, `PAGE_SIZE_DEFAULT`, `PAGE_SIZE_MAX`
- `WORKLOADPILOT_OBS_`: `LOG_LEVEL` (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`), `LOG_FORMAT` (`json`, `console`), `METRICS_ENABLED`, `METRICS_PORT`
