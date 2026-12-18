# M06 — Kubernetes Adapter & Job Builder

## 1. Purpose

M06 provides the boundary layer between WorkloadPilot's pure-Python domain (`src/workloadpilot/domain/`) and the official Kubernetes Python client (`src/workloadpilot/kubernetes/`). It translates validated `BatchWorkflow` stages into deterministic, security-hardened `batch/v1` Kubernetes Jobs, manages Job/CustomResource API calls behind an abstract protocol, observes Job/Pod runtime state, and converts Kubernetes observations into domain `StageStatus` and `WorkflowStatus` objects.

M06 contains **zero** Kopf operator handlers (`@kopf.on`) and keeps `src/workloadpilot/domain/` free of any `kubernetes` imports.

---

## 2. Module Overview (`src/workloadpilot/kubernetes/`)

1. **`job_builder.py` — Deterministic, Security-Hardened Job Builder**
   - `build_stage_job()` / `build_stage_job_by_name()` construct `client.V1Job` objects with:
     - Deterministic naming via `format_job_name(workflow, stage, attempt=attempt)` (63-char Pod-label budget)
     - `backoff_limit=0`, `completions=1`, `parallelism=1` (WorkloadPilot manages retries deterministically)
     - `active_deadline_seconds` from `resolve_effective_stage_timeout()` (optionally capped by `JobBuilderConfig.active_deadline_seconds_cap`)
     - `ttl_seconds_after_finished` from `resolve_effective_ttl_seconds()`
     - Standard labels (`app.kubernetes.io/managed-by`, `app.kubernetes.io/part-of`, `workflows.workloadpilot.dev/workflow`, `workflows.workloadpilot.dev/stage`, `workflows.workloadpilot.dev/attempt`) plus workflow labels
     - Controller `V1OwnerReference` (`workflows.workloadpilot.dev/v1alpha1`, `BatchWorkflow`) when `metadata.uid` is present (and enforceable via `require_owner_uid=True`)
     - Security defaults: `restart_policy="Never"`, `automount_service_account_token=False`, Pod & container `run_as_non_root=True`, non-root UID/GID/fsGroup (`10001`), `allow_privilege_escalation=False`, `read_only_root_filesystem=True`, `capabilities.drop=["ALL"]`, and `seccomp_profile.type="RuntimeDefault"`
     - Resource request/limit merging with `JobBuilderConfig` defaults and `validate_resource_bounds()`
     - Rejection of plaintext sensitive environment variable values (`reject_plaintext_secret_env=True`) and sensitive annotation keys
   - `validate_job_spec()` verifies structural and Pod-security invariants before submission.
   - `redact_job_for_logging()` produces sanitized Job summaries with sensitive env/annotation keys and inline `Bearer` tokens masked with `[REDACTED]`.

2. **`client.py` — Official Kubernetes Python Client Adapter**
   - `KubernetesClientPort` (`@runtime_checkable Protocol`) decouples future operator/API layers from the concrete Kubernetes SDK.
   - `OfficialKubernetesAdapter` wraps `client.BatchV1Api`, `client.CustomObjectsApi`, and `client.CoreV1Api`:
     - Job lifecycle: `create_job`, `get_job`, `list_workflow_jobs(..., stage_name=...)`, `delete_job(..., propagation_policy=...)`, `list_job_pods`
     - Custom resource operations: `get_workflow`, `list_workflows`, `patch_workflow_status`
   - `load_kubernetes_api_client()` loads in-cluster or kubeconfig credentials and wraps `ConfigException` into sanitized `KubernetesAdapterError`.
   - Typed error translation (`_translate_api_exception` + `is_retryable_k8s_error`):
     - **Retryable (`retryable=True`):** `KubernetesConflictError` (`409`), `KubernetesTransientError` (`408`, `429`, `500`, `502`, `503`, `504`)
     - **Non-retryable (`retryable=False`):** `KubernetesNotFoundError` (`404`), `KubernetesPermissionError` (`401`, `403`), `KubernetesValidationError` (`400`, `422`), and other `4xx` `KubernetesAdapterError`s

3. **`observers.py` — Job & Pod Observers**
   - `observe_job(job)` normalizes `V1Job` conditions (`Complete`, `Failed`), active/succeeded/failed counts, attempt/stage labels, UTC timestamps, and sanitized messages into `JobObservation(state=Active|Succeeded|Failed|Unknown)`.
   - `observe_pod_termination(pod)` and `select_latest_pod_termination(pods)` inspect container `terminated`, `waiting`, `last_state.terminated`, init containers, and Pod-level status reasons/messages with secret redaction.

4. **`status.py` — Workflow & Stage Status Conversion**
   - `initialize_workflow_status()`, `apply_job_observation_to_stage_status()`, `build_workflow_status()`, `build_workflow_status_patch()`, `parse_workflow_status()`, and `parse_batch_workflow()` bridge Kubernetes observations back to M05 `StageStatus` / `WorkflowStatus` and `.status` merge-patch payloads.

---

## 3. Deferred to M07+

- Kopf operator startup, `@kopf.on` resource watchers, and reconciliation loop (`src/workloadpilot/operator/`)
- Live `kind` cluster integration tests (blocked until `docker`, `kubectl`, and `kind` are installed on `PATH`)
