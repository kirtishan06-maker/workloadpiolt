# M02 — BatchWorkflow CRD & Domain Schema

## 1. What Is a `BatchWorkflow`?

A `BatchWorkflow` is a namespaced Kubernetes Custom Resource (`workflows.workloadpilot.dev/v1alpha1`) that declares a multi-stage containerized batch workflow. Users author the desired workflow stages, dependencies, resource requests/limits, timeouts, and retry policies declaratively in YAML.

M02 establishes the **authoritative contract** between:
- YAML manifests submitted by users,
- The Kubernetes API server schema (`config/crd/batchworkflows.yaml`), and
- WorkloadPilot's Kubernetes-independent Python domain models (`src/workloadpilot/domain/`).

---

## 2. Resource Structure

Every `BatchWorkflow` manifest follows standard Kubernetes structure:

```yaml
apiVersion: workflows.workloadpilot.dev/v1alpha1
kind: BatchWorkflow
metadata:
  name: my-workflow
  namespace: default
spec:
  maxParallelStages: 4
  failurePolicy: FailFast
  suspend: false
  timeoutSeconds: 3600
  ttlSecondsAfterFinished: 3600
  defaultRetryPolicy:
    maxRetries: 1
    backoffSeconds: 10
    maxBackoffSeconds: 300
    backoffMultiplier: 2.0
    jitter: true
  stages:
    - name: extract
      image: python:3.12-slim
      command: ["python", "-c"]
      args: ["print('extract')"]
    - name: transform
      image: python:3.12-slim
      dependsOn: ["extract"]
```

### Top-Level Fields
- **`metadata` (`WorkflowMetadata`)**: `name` (DNS-1123 label, required), `namespace` (default `"default"`), `labels`, `annotations`, plus optional server-managed `uid` and `generation`.
- **`spec` (`WorkflowSpec`)**:
  - `stages` (`list[WorkflowStage]`, min 1): Stage definitions.
  - `maxParallelStages` (`int`, `1..100`, default `4`): Maximum concurrent stages.
  - `failurePolicy` (`FailFast` | `ContinueIndependent`, default `FailFast`).
  - `suspend` (`bool`, default `false`).
  - `timeoutSeconds` (`int`, `1..2592000`, optional).
  - `ttlSecondsAfterFinished` (`int`, `>= 0`, default `3600`, optional).
  - `defaultRetryPolicy` (`RetryPolicy`, optional).
- **`status` (`WorkflowStatus`, optional subresource)**:
  - `phase` (`Pending`, `Running`, `Succeeded`, `Failed`, `Suspended`, `Cancelled`).
  - `observedGeneration`, `message`, `startedAt`, `finishedAt`.
  - `activeStages`, `succeededStages`, `failedStages`.
  - `stages` (`dict[str, StageStatus]`): per-stage `phase` (`Pending`, `Ready`, `Running`, `Retrying`, `WaitingApproval`, `Succeeded`, `Failed`, `Skipped`), `attempts`, `currentJobName`, `reason`, `message`, `startedAt`, `finishedAt`, `lastExitCode`.

---

## 3. How Stages and Dependencies Work

- Each stage has a unique `name` formatted as a **Kubernetes DNS-1123 label** (`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, max 63 characters). Using DNS-1123 labels (e.g., `download-dataset`, `train-model`) allows future operator milestones to construct deterministic Kubernetes Job names directly from workflow and stage identifiers.
- A stage specifies upstream prerequisites using `dependsOn: [...]`.
  - Stages with an empty `dependsOn` list have no upstream prerequisites.
  - Multiple stages sharing the same upstream dependency (for example `train-model` and `feature-analysis` both depending on `preprocess`) represent parallel branches.
  - Downstream stages (for example `evaluate` depending on both `train-model` and `feature-analysis`) represent fan-in synchronization points.

---

## 4. How Users Define Workflows in YAML

Three complete reference manifests live in `examples/`:

1. [sequential-workflow.yaml](../examples/sequential-workflow.yaml) — linear 3-stage pipeline (`ingest -> transform -> publish`).
2. [parallel-workflow.yaml](../examples/parallel-workflow.yaml) — fan-out / fan-in ML workflow (`download-dataset -> preprocess -> (train-model || feature-analysis) -> evaluate -> publish-report`).
3. [retry-resource-workflow.yaml](../examples/retry-resource-workflow.yaml) — `defaultRetryPolicy`, per-stage `retryPolicy` overrides, CPU/memory `requests` & `limits`, `ContinueIndependent` failure policy, `workingDir`, and environment variables.

In Python, YAML manifests are loaded via `BatchWorkflow.from_yaml(raw_yaml)` (using `yaml.safe_load`) and serialized back to Kubernetes-ready camelCase dicts with `workflow.to_k8s_dict()`.

---

## 5. How Validation Works

Validation happens in two aligned layers:

1. **Kubernetes CRD OpenAPI v3 Structural Schema (`config/crd/batchworkflows.yaml`)**:
   - Enforces types, required fields (`spec`, `stages`, `stage.name`, `stage.image`, `env.name`), enum values, regex patterns (DNS-1123 names, POSIX env var names, CPU/memory quantities), numeric bounds, and `status` subresource isolation.
   - Complies with Kubernetes `apiextensions.k8s.io/v1` structural schema constraints (no `additionalProperties: false` alongside `properties`).
2. **Python Domain Validation (`src/workloadpilot/domain/validation.py` & `models.py`)**:
   - Rejects missing/invalid workflow, namespace, and stage names.
   - Rejects empty stage lists, duplicate stage names, duplicate dependencies, self-dependencies, and references to nonexistent stages.
   - Rejects missing/malformed container image references.
   - Rejects invalid environment variable names and duplicate env var definitions within a stage.
   - Parses CPU (millicores) and memory (bytes) quantities, rejecting non-positive or malformed quantities and ensuring `requests <= limits`.
   - Enforces retry bounds (`max_backoff_seconds >= backoff_seconds`, finite `backoff_multiplier` in `1.0..10.0`).
   - Enforces stage `timeoutSeconds <= workflow timeoutSeconds` and `finishedAt >= startedAt` on status objects.
   - Forbids unknown fields in `spec` (`extra="forbid"`) while ignoring Kubernetes server-managed `metadata` fields (`extra="ignore"`).

---

## 6. Scope Boundaries: M02 vs. Deferred Milestones

### Implemented in M02
- Domain enums (`WorkflowPhase`, `StagePhase`, `FailurePolicy`, `PullPolicy`)
- Typed Pydantic v2 models (`BatchWorkflow`, `WorkflowMetadata`, `WorkflowSpec`, `WorkflowStage`, `WorkflowStatus`, `StageStatus`, `RetryPolicy`, `ResourceRequirements`, `ResourceQuantities`, `EnvVar`)
- Deterministic structural & cross-field validation (including stage dependency reference checks)
- Structural Kubernetes CRD (`config/crd/batchworkflows.yaml`)
- Example YAML workflows (`examples/*.yaml`) and unit tests (`tests/unit/domain/`)

### Intentionally Deferred to Later Milestones
- **M03 / M04 (DAG Engine):** Full cycle detection (e.g. `A -> B -> A`), Kahn's topological sorting, and ready-stage calculation.
- **M05 (State Machine & Retry):** Legal phase transitions, exponential backoff calculation, and deadlines.
- **M06 / M07 (Kubernetes Adapter & Kopf Operator):** Building Kubernetes Jobs, Pod security hardening, watching `BatchWorkflow` resources, and writing `.status`.
- **Cluster CRD Installation (`kubectl apply -f config/crd/batchworkflows.yaml`):** Deferred until `docker`, `kubectl`, and `kind` are installed on the host.
