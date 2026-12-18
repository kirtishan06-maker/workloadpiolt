# WorkloadPilot — Architecture

WorkloadPilot is a **Python-first, Kubernetes-native batch workflow orchestration platform**.

## Layered Design

1. **Domain Layer (`src/workloadpilot/domain/`)** — Pure Python, zero `kubernetes` or `kopf` imports:
   - `models.py`, `enums.py` — `BatchWorkflow`, `WorkflowSpec`, `WorkflowStage`, `WorkflowStatus`, `StageStatus`, `StatusCondition`, `requires_approval`
   - `validation.py`, `validator.py`, `policies.py` — Hardened YAML parsing, Decimal resource normalization, Kubernetes naming rules, explicit policy inheritance
   - `dag.py` — Immutable `WorkflowDAG`, deterministic `O(V + E)` FIFO Kahn sort, iterative cycle reconstruction
   - `state_machine.py`, `retry_policy.py` — Legal phase transitions, `FailFast`/`ContinueIndependent`, bounded exponential backoff with jitter, UTC deadlines
   - `decisions.py`, `admission.py` — Explainable scheduling reason codes and resource-aware admission control
2. **Kubernetes Layer (`src/workloadpilot/kubernetes/`)** — Official `kubernetes` Python client:
   - `client.py` — `KubernetesClientPort`, `WorkflowControlClientPort`, `OfficialKubernetesAdapter`, bounded transient retries with `Retry-After`
   - `job_builder.py`, `security.py` — Deterministic non-root `V1Job` builder and Job/Workflow/RBAC security auditor
   - `observers.py`, `status.py` — Job/Pod observers, `resourceVersion`-aware status patching, conflict-safe merging
3. **Observability (`src/workloadpilot/observability/`)**:
   - `logging.py` — JSON/console structured logging with correlation context and secret redaction
   - `events.py` — Sanitized, length-bounded Kubernetes `EventRecorder`
   - `metrics.py` — Prometheus `OperatorMetrics` + stdlib WSGI `/metrics` server
4. **Operator (`src/workloadpilot/operator/`)** — Kopf reconciliation loop:
   - `reconciler.py`, `recovery.py`, `coordination.py`, `probes.py`, `handlers.py`, `app.py`
5. **API (`src/workloadpilot/api/`)** — Modular FastAPI backend reading live Kubernetes state directly (no shadow database).
6. **Dashboard (`web/`)** — React + TypeScript + Vite + Tailwind CSS + TanStack Query + React Flow + Recharts connected directly to FastAPI.
