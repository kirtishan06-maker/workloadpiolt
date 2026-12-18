# WorkloadPilot M08 — Reliability & Recovery

## Overview

M08 hardens the WorkloadPilot Python Kopf operator and Kubernetes adapter for restart safety, multi-replica coordination, API fault tolerance, strict Job ownership verification, global workflow concurrency enforcement, conflict-safe status updates, and graceful lifecycle management.

All domain logic (`src/workloadpilot/domain/`) remains strictly independent of `kubernetes` and `kopf`.

## Implemented Components

### 1. API Reliability (`src/workloadpilot/kubernetes/client.py`)
- Typed transient errors:
  - `KubernetesRateLimitError` (HTTP `429`, captures `Retry-After`)
  - `KubernetesTimeoutError` (HTTP `408`, `TimeoutError`, `urllib3.exceptions.ReadTimeoutError`)
  - `KubernetesConnectionError` (`ConnectionError`, `NewConnectionError`, `MaxRetryError`, `urllib3.exceptions.HTTPError`)
- `parse_retry_after_header()` parses integer/float seconds and RFC 2822 HTTP-date values.
- `RetryConfig` and `execute_with_retry()` implement bounded exponential backoff with jitter and `Retry-After` flooring, using injectable `sleep` and `rng` for deterministic tests.
- Non-retryable errors (`400`, `401`, `403`, `404`, `422`) fail immediately without retrying.
- `OfficialKubernetesAdapter.create_job()` and `patch_workflow_status()` explicitly **do not** blindly retry `409 Conflict` so the reconciler performs ownership verification / fresh read & merge.

### 2. Job Rediscovery, Ownership Verification & Adoption (`src/workloadpilot/operator/recovery.py`)
- `verify_job_ownership(job, workflow)` verifies:
  - Namespace match
  - `app.kubernetes.io/managed-by=workloadpilot`
  - `workflows.workloadpilot.dev/workflow` match
  - `workflows.workloadpilot.dev/stage` exists in workflow spec
  - `workflows.workloadpilot.dev/attempt` parses as integer `>= 1`
  - `workflows.workloadpilot.dev/workflow-uid` annotation matches when both UIDs exist
  - `ownerReferences` match `apiVersion`, `kind=BatchWorkflow`, `name`, and `uid` when present
- `discover_workflow_jobs()` separates verified Jobs from rejected Jobs and deterministically selects the canonical Job when duplicate Jobs exist for the same `(stage, attempt)` (`Succeeded > Active > Failed > Unknown`, then newest `start_time`).
- `repair_stale_stage_status()` and `repair_workflow_started_at()` conservatively repair:
  - `Running` stage with `attempts=0` (restores from verified Job or `1`)
  - `Running` stage referencing a stale/missing Job name when a verified Job for `(stage, attempt)` exists
  - `Retrying` stage missing `nextRetryAt` (sets to current UTC time)
  - `Succeeded` stage with `attempts=0` (restores from verified succeeded Job, or resets to `Pending` if no verified succeeded Job exists — never fakes success)
  - Missing workflow `startedAt` when stage timestamps already exist

### 3. Global Concurrency & Queueing (`src/workloadpilot/operator/reconciler.py`)
- Enforces `OperatorSettings.max_concurrent_workflows` strictly on unstarted `PENDING` workflows.
- **Never blocks already-running workflows.**
- When full, keeps the workflow `Pending`, sets condition `Queued=True` (`reason=ConcurrencyLimitReached`), persists an explanatory message, emits `WorkflowQueued`, and records `workloadpilot_workflows_queued_total`.
- Uses deterministic FIFO admission ordered by `(creationTimestamp, namespace, name)`.
- `admit_queued_workflows()` admits queued workflows when running workflows complete, fail, or suspend, emitting `WorkflowAdmitted` and updating `Queued=False` (`reason=CapacityAvailable`).

### 4. Cross-Replica Coordination (`src/workloadpilot/operator/coordination.py`)
- `KubernetesLeaseCoordinator` implements leader election using `coordination.k8s.io/v1` `Lease` objects with optimistic concurrency (`resourceVersion`), expiry takeover, renewal, and voluntary release on shutdown.
- `SingleActiveReconcilerGuard` provides explicit single-replica mode when `leader_election_enabled=False`.
- Non-leader replicas safely defer reconciliations (`ReconcileResult.deferred=True`, event `DeferredNotLeader`) instead of creating duplicate Jobs or fighting over status.
- Added least-privilege `coordination.k8s.io/leases` RBAC rule (`get`, `create`, `update`, `patch`) in `config/rbac/role.yaml`.

### 5. Status Reliability (`src/workloadpilot/domain/models.py`, `config/crd/batchworkflows.yaml`, `src/workloadpilot/kubernetes/status.py`)
- Added backward-compatible optional `StatusCondition` list (`status.conditions`) to `WorkflowStatus` and the `BatchWorkflow` CRD.
- `build_workflow_status_patch(status, resource_version=...)` omits empty `conditions` for backward compatibility and attaches `metadata.resourceVersion` for optimistic concurrency.
- `merge_status_conditions()` preserves `lastTransitionTime` when a condition's status does not change.
- `merge_workflow_statuses()` prevents regressing terminal phases, preserves earliest `startedAt`, preserves highest `attempts`, keeps monotonic `observedGeneration`, and merges conditions safely on `409 Conflict`.

### 6. Lifecycle & Observability (`src/workloadpilot/operator/probes.py`, `handlers.py`, `app.py`, `src/workloadpilot/observability/metrics.py`)
- Startup performs lease acquisition and `recover_all_workflows()` sweep before marking readiness `true`.
- Graceful shutdown marks `shutting_down=True`, refuses new reconciliations, drains in-flight reconciliations (`wait_for_in_flight`), and releases the coordination Lease.
- `OperatorMetrics` exposes Prometheus counters/gauges for reconciliations, conflicts, API retries, adopted/rejected Jobs, queued/admitted workflows, stale-state repairs, running/queued gauges, leadership status, and recovery completion without exposing secrets.

## Known Limitations
- Live Kubernetes cluster testing (`kind`, `kubectl`, Docker) could not be executed in this environment because those binaries are not installed on `PATH`.
- Kubernetes Lease renewal currently runs via `acquire()`/`renew()`; a dedicated background lease-renewal loop should be validated under real cluster latency during cluster E2E testing.
