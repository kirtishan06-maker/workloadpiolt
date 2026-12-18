# WorkloadPilot — Implementation Status & Repository Audit

**Audit Date:** 2026-12-16  
**Last Updated:** 2026-12-17  
**Auditor:** Principal Architect / Engineering Agent  
**Repository Path:** `c:\Users\KIRTISHAN\workloadpiolt`  
**Remote Origin:** `https://github.com/kirtishan06-maker/workloadpiolt.git`  
**Current Milestone:** M06 — Kubernetes Adapter and Job Builder

---

## 1. Executive Summary

The repository at `c:\Users\KIRTISHAN\workloadpiolt` is a **fresh, empty Git repository** (unborn `main` branch, 0 local commits, 0 remote refs on `origin`). No application code, Python packages, Go remnants, Kubernetes manifests, CRDs, frontend code, tests, or documentation files exist yet.

Because there are **no Go files or Kubebuilder artifacts** in the repository, no Go-to-Python removal/migration plan is required; development can proceed directly as a clean Python-first implementation starting at **M1 — Python Foundation** once this M0 audit is approved.

---

## 2. Repository Inspection Findings (M0 Checklist)

| Audit Area | Findings |
|---|---|
| **1. Entire Repository** | Only the `.git` directory exists at the repository root (`c:\Users\KIRTISHAN\workloadpiolt`). No source directories (`src/`, `web/`, `deploy/`, `tests/`, `examples/`, `docs/`) exist. |
| **2. Project Blueprint** | No standalone blueprint file exists in the repository; the supplied *WorkloadPilot Python-First Master Blueprint* in the development instructions serves as the source of truth. |
| **3. README & Documentation** | `README.md` and `docs/` (`MASTER_SPEC.md`, `ARCHITECTURE.md`, `API.md`, `SECURITY.md`, `DEMO_SCRIPT.md`, `IMPLEMENTATION_STATUS.md`) were all absent prior to this audit report. |
| **4. Git Status** | `On branch main`, `No commits yet`, `nothing to commit`. |
| **5. Branches & Commit History** | `main` is an unborn branch (no commits yet). `git ls-remote origin` returned 0 refs/commits on `https://github.com/kirtishan06-maker/workloadpiolt.git`. |
| **6. Existing Python Implementation** | None (`pyproject.toml`, `src/workloadpilot/`, and lockfiles do not exist). |
| **7. Existing Go Files** | None (`go.mod`, `*.go`, Kubebuilder, `controller-runtime`, and `envtest` files do not exist). No Go removal is needed. |
| **8. Dependencies & Lockfiles** | None present in the repository (`pyproject.toml`, `requirements*.txt`, `uv.lock`, `poetry.lock`, `package.json`, `package-lock.json` are absent). |
| **9. Tests & Execution Results** | None present (`tests/` does not exist; no tests can be executed in M0). |
| **10. Kubernetes Manifests & CRDs** | None present (`deploy/crds/`, `deploy/rbac/`, `deploy/kustomize/`, `deploy/helm/`, `examples/` do not exist). |
| **11. Frontend Implementation** | None present (`web/` does not exist). |
| **12. Incomplete / Duplicated / Broken Code** | None present (greenfield repository). |

---

## 3. Milestone Classification

| Milestone | Name | Status | Notes |
|---|---|---|---|
| **M0** | Repository Audit | **IMPLEMENTED** | Audit executed, `docs/IMPLEMENTATION_STATUS.md` created (`2c7648c`), pushed to `origin/milestone/m00-repository-audit` and `origin/main`. |
| **M1** | Python Foundation | **IMPLEMENTED** | `pyproject.toml`, `requirements.lock`, `src/workloadpilot/` package layout, Pydantic v2 settings, structured logging with secret redaction, Ruff, strict mypy, and pytest suite verified (`19e188f` on `main`). |
| **M2** | CRD and Schema | **IMPLEMENTED** | `BatchWorkflow` (`workflows.workloadpilot.dev/v1alpha1`) Pydantic v2 models, structural OpenAPI v3 CRD (`config/crd/batchworkflows.yaml`), 3 example YAML workflows, docs, and unit tests (`27021c5` on `main`). |
| **M3** | Domain Validation | **IMPLEMENTED** | Hardened duplicate-key-safe YAML ingestion, per-resource Kubernetes naming & attempt-suffixed Job name validation, Decimal resource normalization, explicit bounded policy inheritance (`policies.py`), and multi-issue structured validation (`validator.py`) (`51307fc` on `main`). |
| **M4** | DAG Engine | **IMPLEMENTED** | Immutable pure-Python `WorkflowDAG` (`dag.py`), `O(V + E)` deterministic FIFO Kahn topological sort, execution levels, iterative cycle reconstruction, ancestors/descendants, basic readiness (`completed` + `pending`), and `validate_workflow()` cycle integration (`ac85c10` on `main`). |
| **M5** | State Machine and Retry | **IMPLEMENTED** | Workflow/stage state machines (`state_machine.py`), `FailFast`/`ContinueIndependent` failure policies with termination requests, controlled `begin_stage_attempt()`, bounded exponential backoff with deterministic jitter, UTC deadlines, and restart-safe `StageStatus`/CRD timestamps (`attemptStartedAt`, `attemptFinishedAt`, `nextRetryAt`) (`b09f501` on `main`). |
| **M6** | Kubernetes Adapter and Job Builder | **IMPLEMENTED** | Official Kubernetes Python client adapter (`client.py`) with `KubernetesClientPort` and retryable/non-retryable error classification, deterministic security-hardened `V1Job` builder (`job_builder.py`), Job/Pod observers (`observers.py`), status conversion helpers (`status.py`), docs, and mocked unit tests on `milestone/m06-kubernetes-adapter`. |
| **M7** | Kopf Operator | **IMPLEMENTED** | Kopf handlers, reconciler, probes, manifests, and operator tests committed on `milestone/m07-kopf-operator` (`1369457`). |
| **M8** | Reliability | **IMPLEMENTED** | Restart recovery, Job ownership verification, duplicate resolution, global `max_concurrent_workflows` queueing/FIFO admission, `KubernetesLeaseCoordinator`, API retry/backoff with `Retry-After`, `resourceVersion`-aware status merging, stale-state repair, graceful drain, and Prometheus reliability metrics (uncommitted working tree pending user review). |
| **M9** | Security and Observability | **IMPLEMENTED** | Workload/Job/RBAC security auditor (`security.py`), enhanced secret redaction (`logging.py`), sanitized Kubernetes `EventRecorder` (`events.py`), reconciliation latency/security/event Prometheus metrics + WSGI `/metrics` server (`metrics.py`), `NetworkPolicy`, metrics `Service`, and unit/manifest tests (uncommitted; tests not run per user request). |
| **M10** | FastAPI Backend | **IMPLEMENTED** | Modular FastAPI app (`src/workloadpilot/api/`), fail-closed namespace RBAC, ownership-filtered attempt history, low-cardinality route metrics, explicit CORS, OpenAPI schemas, and unit tests. **Verified locally** (pytest, ruff, mypy); live cluster validation pending. |
| **M11** | React Dashboard | **IMPLEMENTED** | React + TypeScript + Vite + Tailwind + TanStack Query + React Flow + Recharts dashboard in `web/` connected directly to FastAPI with Overview, Workflows, Create Wizard (dependency editor + approval gate), Workflow Detail (DAG viewer, stage detail, approve/reject, scheduler explanations, failure replay timeline), loading/empty/error states, and Vitest test. **Verified locally** (`tsc --noEmit`, `vitest run`, `vite build`); browser E2E pending. |
| **M12** | Release Engineering | **IMPLEMENTED** | `Dockerfile.operator`, `Dockerfile.api`, `web/Dockerfile`, Kustomize base (`deploy/kustomize/base/`), Helm chart (`deploy/helm/workloadpilot/`), GitHub Actions CI (`.github/workflows/ci.yml` with pytest/ruff/mypy/frontend/Trivy/CycloneDX SBOM), and `docs/{ARCHITECTURE,API,SECURITY,DEMO_SCRIPT}.md`. **Static YAML verified**; Docker build, Helm rendering, Kustomize build, and live cluster deployment NOT executed locally (tools absent). |
| **M13** | Innovation Features | **IMPLEMENTED** | Explainable scheduler (`domain/decisions.py` + `/explanations`), Failure Replay Timeline (`/timeline`), Human Approval Gate (`requires_approval`, CRD field, reconciler annotation handling, `/approve` & `/reject`), and Resource-Aware Admission (`domain/admission.py`). **Verified locally** (unit + reconciler + API tests); optional AI Incident Explainer not implemented. |

---

## 4. Environment & Toolchain Audit

Verified directly on the host machine during M0:

### Available Tools
- **Python:** `Python 3.14.0` (`C:\Users\KIRTISHAN\AppData\Local\Programs\Python\Python314\python.exe`)
  - Satisfies `Python 3.12+` requirement. *(Note: during M1 we must verify `kopf` and `kubernetes` wheel/runtime compatibility on Python 3.14.)*
- **pip:** `25.2`
- **Ruff:** `0.17.6`
- **mypy:** `2.4.1`
- **pytest:** `9.2.0`
- **Node.js / npm:** `v24.17.0` / `11.13.0`
- **Git:** `C:\Program Files\Git\cmd\git.exe` (configured `user.name=kirtishan`, `user.email=kirtishan5@gmail.com`)

### Missing Tools (Blockers for Cluster / Container / Packaging Validation Unless Installed)
- **Docker:** `NOT FOUND` (required for container image builds and running `kind`)
- **kind:** `NOT FOUND` (required for M2 CRD validation, M7 operator validation, M8 recovery tests, M12 fresh-clone cluster verification)
- **kubectl:** `NOT FOUND` (required for applying CRDs/manifests and inspecting cluster resources)
- **Helm:** `NOT FOUND` (required for M12 Helm chart linting/deployment validation)
- **Kustomize:** `NOT FOUND` (required for M12 Kustomize build validation)
- **uv / poetry:** `NOT FOUND` (`pip` + `venv` / `pip-tools` can be used for M1, or `uv` can be installed)
- **Pyright:** `NOT FOUND` (`mypy` `2.4.1` is installed and satisfies the `mypy or Pyright` gate)
- **pnpm:** `NOT FOUND` (`npm` `11.13.0` is available for M11 frontend work)

> **Honest Blocker Notice:** Real Kubernetes cluster validation (`kind` + `kubectl` + `docker`) cannot be executed until Docker, `kubectl`, and `kind` are installed on the machine. Mocked tests will never be reported as real cluster validation.

---

## 5. Git & Next-Step Readiness

1. **M0 (`2c7648c`)**, **M1 (`19e188f`)**, **M2 (`27021c5`)**, **M3 (`51307fc`)**, **M4 (`ac85c10`)**, and **M5 (`b09f501`)** are merged and pushed on `origin/main`.
2. **M6 — Kubernetes Adapter and Job Builder** is implemented on `milestone/m06-kubernetes-adapter` (awaiting user review/approval before committing/pushing/merging).
3. **Next Milestone:** **M7 — Kopf Operator** (pending approval).

---

## 6. Milestone Log — M1 (Python Foundation)

### What Was Implemented
- **Package & Dependency Management:** Added `pyproject.toml` (PEP 621 metadata, `setuptools` backend, Python `>=3.12`, runtime dependencies including `kopf`, `kubernetes`, `fastapi`, `pydantic`, `pydantic-settings`, `prometheus-client`, `pyyaml`, `uvicorn`, and dev dependencies including `pytest`, `pytest-asyncio`, `pytest-cov`, `httpx`, `ruff`, `mypy`, `types-PyYAML`). Generated pinned `requirements.lock`.
- **Package Layout:** Created `src/workloadpilot/` with `py.typed` marker and subpackages (`domain`, `operator`, `kubernetes`, `api`, `observability`) plus `tests/{unit,integration,e2e}`.
- **Typed Configuration:** Implemented immutable Pydantic v2 settings in `src/workloadpilot/operator/settings.py` (`OperatorSettings`) and `src/workloadpilot/config.py` (`WorkloadPilotSettings`, `ApiSettings`, `ObservabilitySettings`, `get_settings`, `clear_settings_cache`).
- **Structured Logging:** Implemented `src/workloadpilot/observability/logging.py` with `JsonLogFormatter`, `ConsoleLogFormatter`, `contextvars`-backed `log_context`, `configure_logging`, `get_logger`, and recursive sensitive-field + inline Bearer token redaction.
- **Quality & Testing Tooling:** Configured Ruff (`E,W,F,I,N,UP,B,SIM,RUF`), strict mypy (`strict = true`, `python_version = "3.12"`), and pytest with branch coverage.

### Architectural Decisions
- Kept configuration and logging completely independent of Kubernetes APIs or network calls so domain/operator modules stay unit-testable without a cluster.
- Used Python stdlib `logging` + `contextvars` with explicit JSON/console formatters and key-based redaction rather than adding extra third-party logging dependencies.
- Isolated project installation inside `.venv` (gitignored) and generated a portable `requirements.lock` excluding editable local paths (`pip freeze --exclude-editable`).

### Tests & Checks Executed (M1)
- `.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing` → **29 passed in 2.80s**, **97% total branch coverage** (0 warnings).
- `.\.venv\Scripts\ruff.exe check .` → **All checks passed!**
- `.\.venv\Scripts\ruff.exe format --check .` → **18 files already formatted**.
- `.\.venv\Scripts\mypy.exe src tests` → **Success: no issues found in 16 source files**.
- `.\.venv\Scripts\python.exe -c "import workloadpilot, kopf, kubernetes, fastapi, pydantic, pydantic_settings, prometheus_client; print(workloadpilot.__version__)"` → **`0.1.0`** (verified clean editable install & Python 3.14.0 wheel imports).

### Known Limitations
- `docker`, `kind`, `kubectl`, `helm`, and `kustomize` remain absent on `PATH`; cluster validation starting in M2 will require installing `docker`, `kubectl`, and `kind`.

---

## 7. Milestone Log — M02 (CRD & Schema)

### What Was Implemented
- **Domain Enums (`src/workloadpilot/domain/enums.py`):** `WorkflowPhase`, `StagePhase`, `FailurePolicy`, `PullPolicy`.
- **Deterministic Validation (`src/workloadpilot/domain/validation.py`):** DNS-1123 label validation (`validate_dns_label`), POSIX env var validation (`validate_env_var_name`), OCI/Docker image reference validation (`validate_image_reference`), Kubernetes CPU millicore & memory byte parsers (`parse_cpu_millicores`, `parse_memory_bytes`), request <= limit resource checks (`validate_resource_bounds`), finite retry multiplier checks (`validate_finite_multiplier`), and stage uniqueness / dependency reference checks (`validate_stage_references`).
- **Typed Domain Models (`src/workloadpilot/domain/models.py`):** `BatchWorkflow`, `WorkflowMetadata`, `WorkflowSpec`, `WorkflowStage`, `WorkflowStatus`, `StageStatus`, `RetryPolicy`, `ResourceRequirements`, `ResourceQuantities`, and `EnvVar`, supporting both Python `snake_case` attributes and Kubernetes `camelCase` aliases (`populate_by_name=True`), plus `from_yaml` and `to_k8s_dict`.
- **Kubernetes CRD (`config/crd/batchworkflows.yaml`):** `apiextensions.k8s.io/v1` CRD for `BatchWorkflow` (`workflows.workloadpilot.dev/v1alpha1`, Namespaced, `status` subresource, printer columns, structural OpenAPI v3 schema).
- **Example Manifests (`examples/`):** `sequential-workflow.yaml`, `parallel-workflow.yaml`, `retry-resource-workflow.yaml`.
- **Documentation:** Added `docs/M02-CRD-SCHEMA.md` and updated `README.md`.

### Architectural Decisions
- Kept domain models and validation completely independent of Kubernetes Python client models and Kopf handlers.
- Enforced strict schema validation on `spec` and sub-models (`extra="forbid"`) while allowing server-managed `ObjectMeta` fields in `WorkflowMetadata` (`extra="ignore"`).
- Followed Kubernetes `apiextensions.k8s.io/v1` structural schema rules in `config/crd/batchworkflows.yaml` (avoiding combining `properties` and `additionalProperties` on the same node, while using `additionalProperties` for the `status.stages` map).
- Deferred DAG cycle detection, topological sorting, and ready-stage scheduling to M03/M04.

### Tests & Checks Executed (M02)
- `.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing` → **113 passed in 10.57s**, **97% total branch coverage** (`enums.py` 100%, `models.py` 97%, `validation.py` 96%).
- `.\.venv\Scripts\ruff.exe check .` → **All checks passed!**
- `.\.venv\Scripts\ruff.exe format --check .` → **27 files already formatted**.
- `.\.venv\Scripts\mypy.exe src tests` → **Success: no issues found in 24 source files**.

### Known Limitations
- Live cluster CRD validation (`kubectl apply --dry-run=server` / `kind`) was **not performed** because `docker`, `kubectl`, and `kind` are unavailable on `PATH`. All YAML, structural OpenAPI schema invariants, and example manifests were validated locally through Python tests.

---

## 8. Milestone Log — M03 (Domain Validation)

### What Was Implemented
- **Hardened YAML Parsing (`src/workloadpilot/domain/validation.py`):** `_DuplicateKeySafeLoader` and `parse_workflow_yaml_dict` rejecting duplicate keys at any depth, multi-document streams, empty/comment-only inputs, non-string inputs, non-mapping roots, and malformed/unsafe YAML tags.
- **Kubernetes Resource-Specific Naming (`src/workloadpilot/domain/validation.py`, `models.py`):** Widened `WorkflowMetadata.name` to Kubernetes DNS-1123 subdomain (253 chars) while keeping Namespace/Stage names at DNS-1123 label (63 chars), added label/annotation key & label value validation, and `format_job_name` / `validate_job_name` enforcing the 63-char Pod-label budget including the attempt suffix (`1 + max_retries`).
- **Exact Resource Normalization (`src/workloadpilot/domain/validation.py`):** Decimal/integer `parse_cpu_millicores`, `parse_memory_bytes`, `normalize_resource_quantities`, and `normalize_stage_resources` rejecting fractional bytes, sub-millicore CPU, and negative/zero values without float precision drift.
- **Explicit Policy Inheritance (`src/workloadpilot/domain/policies.py`):** `resolve_effective_retry_policy`, `resolve_effective_stage_timeout`, `resolve_effective_workflow_timeout`, `resolve_effective_ttl_seconds`, and `resolve_effective_stage_policies` with `stage > workflow > documented bounded default` precedence.
- **Multi-Issue Structured Validator (`src/workloadpilot/domain/validator.py`):** `ValidationSeverity`, `ValidationIssue`, `ValidationResult`, `WorkflowValidationError`, `validate_workflow`, `validate_workflow_dict`, `validate_workflow_yaml`, and `validate_workflow_or_raise` reporting all independent errors (`valid=False`) and warnings (`valid=True` when no errors exist).
- **Documentation:** Added `docs/M03-DOMAIN-VALIDATION.md` and updated `README.md`.

### Architectural Decisions
- Kept model-level structural validation (`models.py`) separate from comprehensive domain validation (`validator.py`) without duplicating field checks: `validate_workflow_dict` delegates schema checks to `BatchWorkflow.model_validate` and converts all Pydantic errors into `ValidationIssue` entries.
- Kept all DAG adjacency structures, cycle detection, Kahn's topological sort, and ready-stage scheduling cleanly deferred to M04.

### Tests & Checks Executed (M03)
- `.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing` → **140 passed in 3.70s**, **96% total branch coverage** (`enums.py` 100%, `models.py` 97%, `policies.py` 100%, `validation.py` 95%, `validator.py` 94%).
- `.\.venv\Scripts\ruff.exe check .` → **All checks passed!**
- `.\.venv\Scripts\ruff.exe format --check .` → **33 files already formatted**.
- `.\.venv\Scripts\mypy.exe src tests` → **Success: no issues found in 30 source files**.

### Known Limitations
- Same host constraint as M02: `docker`, `kubectl`, and `kind` are absent on `PATH`, so live Kubernetes API-server validation remains deferred.

---

## 9. Milestone Log — M04 (DAG Engine)

### What Was Implemented
- **Immutable `WorkflowDAG` (`src/workloadpilot/domain/dag.py`):** Builds `stage_order`, `dependencies` (reverse adjacency), `dependents` (forward adjacency), `in_degree`, `roots`, `leaves`, `topological_order`, and `execution_levels` from `Sequence[StageLike]` or `BatchWorkflow`, exposing `tuple` and `MappingProxyType` structures immutable to callers.
- **Deterministic FIFO Kahn's Algorithm (`O(V + E)`):** Uses `collections.deque` preserving workflow input order for initial roots and adjacency lists, and computes execution waves in `O(V + E)`.
- **Iterative Cycle Detection & Path Reconstruction:** Reconstructs exact forward directed cycle paths (`u -> ... -> u`) iteratively without recursion, raising `DomainValidationError(..., code="DAG_CYCLE_DETECTED")`.
- **Graph Queries & Basic Readiness:** `dependencies_of`, `dependents_of`, iterative `ancestors_of` and `descendants_of`, plus `ready_stages(completed, pending)` / `get_ready_stages()` limited to completed dependencies and pending stages while rejecting unknown stage names (`DAG_UNKNOWN_STAGE`).
- **Validator & M03 Reuse:** Updated `validate_stage_references` in `validation.py` with stable `DAG_*` error codes and integrated `WorkflowDAG.from_stages` into `validate_workflow()` without duplicating schema or metadata checks.
- **Documentation:** Added `docs/M04-DAG-ENGINE.md` and updated `README.md`.

### Architectural Decisions
- Kept M04 strictly limited to pure-Python DAG and dependency analysis; concurrency-limit enforcement, `RUNNING`/`RETRYING` slot accounting, retry-aware scheduling, and failure pruning remain deferred to M05+.

### Tests & Checks Executed (M04)
- `.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing` → **160 passed in 2.61s**, **97% total branch coverage** (`dag.py` 99%, `domain/__init__.py` 100%, `enums.py` 100%, `models.py` 97%, `policies.py` 100%, `validation.py` 95%, `validator.py` 94%).
- `.\.venv\Scripts\ruff.exe check .` → **All checks passed!**
- `.\.venv\Scripts\ruff.exe format --check .` → **36 files already formatted**.
- `.\.venv\Scripts\mypy.exe src tests` → **Success: no issues found in 32 source files**.

### Known Limitations
- Same host constraint as M02/M03: `docker`, `kubectl`, and `kind` are absent on `PATH`.

---

## 10. Milestone Log — M05 (State Machine & Retry)

### What Was Implemented
- **Persistence Additions (`src/workloadpilot/domain/models.py`, `config/crd/batchworkflows.yaml`):** Added optional backward-compatible `attempt_started_at`, `attempt_finished_at`, and `next_retry_at` (`attemptStartedAt`, `attemptFinishedAt`, `nextRetryAt`) to `StageStatus` and the CRD schema with chronological timestamp invariants.
- **State Machine & Failure Policies (`src/workloadpilot/domain/state_machine.py`):** Complete `LEGAL_WORKFLOW_TRANSITIONS` (all 6 `WorkflowPhase` values) and `LEGAL_STAGE_TRANSITIONS` (all 8 `StagePhase` values), `InvalidStateTransitionError` guarding direct generic `Ready -> Running` bypass, `FailFast` and `ContinueIndependent` policy evaluators that never mark `Running` stages `Skipped` and emit `StageTerminationRequest` items, plus `summarize_workflow_counts` and `derive_workflow_phase`.
- **Retry, Backoff, Jitter & Deadlines (`src/workloadpilot/domain/retry_policy.py`):** Controlled `begin_stage_attempt()`, `complete_stage_attempt_succeeded()`, `evaluate_stage_failure()`, `compute_backoff_seconds()` (bounded exponential + equal jitter), `compute_attempt_duration()` (excluding retry backoff), `evaluate_deadlines()`, `evaluate_workflow_deadline()`, `is_retry_backoff_elapsed()`, and `evaluate_retrying_stage()` using timezone-aware UTC datetimes and injectable `Clock`/`RandomSource`.
- **Documentation:** Added `docs/M05-STATE-MACHINE-RETRY.md` and updated `README.md`.

### Architectural Decisions
- Kept M05 100% pure Python with zero Kubernetes API client or Kopf imports.
- Separated workflow deadline detection, retry/attempt prevention, logical failure decisions, and advisory `StageTerminationRequest` emission so Python state transitions never pretend running Kubernetes Jobs have stopped.

### Tests & Checks Executed (M05)
- `.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing` → **173 passed**, **96% total branch coverage** (`models.py` 97%, `state_machine.py` 96%, `retry_policy.py` 95%).
- `.\.venv\Scripts\ruff.exe check .` → **All checks passed!**
- `.\.venv\Scripts\ruff.exe format --check .` → **42 files already formatted**.
- `.\.venv\Scripts\mypy.exe src tests` → **Success: no issues found in 36 source files**.

### Known Limitations
- Same host constraint as M02–M04: `docker`, `kubectl`, and `kind` are absent on `PATH`.

---

## 11. Milestone Log — M06 (Kubernetes Adapter & Job Builder)

### What Was Implemented
- **Deterministic Security-Hardened Job Builder (`src/workloadpilot/kubernetes/job_builder.py`):** `build_stage_job`, `build_stage_job_by_name`, `validate_job_spec`, `redact_job_for_logging`, and `JobBuilderConfig`. Maps container command/args/env/workingDir/imagePullPolicy, merges partial resource requests/limits safely, attaches `OwnerReference` and standard WorkloadPilot labels/annotations, enforces non-root Pod/container security contexts, `allow_privilege_escalation=False`, `capabilities.drop=["ALL"]`, `seccomp_profile=RuntimeDefault|Localhost`, `automount_service_account_token=False`, `backoff_limit=0`, and rejects plaintext sensitive env values or sensitive annotation keys.
- **Official Kubernetes Python Client Adapter (`src/workloadpilot/kubernetes/client.py`):** `KubernetesClientPort` protocol, `OfficialKubernetesAdapter` (`create_job`, `get_job`, `list_workflow_jobs`, `delete_job`, `get_workflow`, `list_workflows`, `patch_workflow_status`, `list_job_pods`), `load_kubernetes_api_client`, and retryable vs non-retryable error hierarchy (`KubernetesConflictError`, `KubernetesTransientError`, `KubernetesNotFoundError`, `KubernetesPermissionError`, `KubernetesValidationError`, `is_retryable_k8s_error`).
- **Job & Pod Observers (`src/workloadpilot/kubernetes/observers.py`):** `observe_job`, `observe_pod_termination`, and `select_latest_pod_termination` with UTC timestamp normalization and Bearer token redaction.
- **Status Conversion (`src/workloadpilot/kubernetes/status.py`):** `initialize_workflow_status`, `apply_job_observation_to_stage_status`, `build_workflow_status`, `build_workflow_status_patch`, `parse_workflow_status`, and `parse_batch_workflow`.
- **Documentation:** Added `docs/M06-KUBERNETES-ADAPTER.md` and updated `README.md`.

### Architectural Decisions
- Preserved clean boundary isolation: `src/workloadpilot/domain/` has zero `kubernetes` or `kopf` imports, and `src/workloadpilot/kubernetes/` has zero `kopf` imports.
- All M06 tests run against mocked `BatchV1Api`, `CustomObjectsApi`, and `CoreV1Api` clients; no live cluster is required or claimed.

### Tests & Checks Executed (M06)
- `.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing` → **241 passed**, **96% total branch coverage**.
- `.\.venv\Scripts\ruff.exe check .` → **All checks passed!**
- `.\.venv\Scripts\ruff.exe format --check .` → **50 files already formatted**.
- `.\.venv\Scripts\mypy.exe src/workloadpilot` and `.\.venv\Scripts\mypy.exe src tests` → **Success: no issues found**.

### Known Limitations
- `docker`, `kubectl`, and `kind` remain absent on `PATH`, so live Kubernetes cluster submission was not executed; all M06 tests use mocked official Kubernetes client responses.
