# WorkloadPilot — M08 Reliability & Recovery Quick Guide

## What M08 Adds

- **Restart recovery sweep** on operator startup (`WorkflowReconciler.recover_all_workflows()`).
- **Strict Job ownership verification** rejecting foreign Jobs by namespace, labels, `workflow-uid` annotation, and `ownerReferences`.
- **Global concurrency enforcement** using `WORKLOADPILOT_OPERATOR_MAX_CONCURRENT_WORKFLOWS` with FIFO `Pending` queueing and automatic admission when capacity frees up.
- **Cross-replica coordination** backed by `coordination.k8s.io/v1` `Lease` objects (`KubernetesLeaseCoordinator`) or explicit single-replica mode (`SingleActiveReconcilerGuard`).
- **API resilience** with bounded exponential backoff, jitter, `Retry-After` parsing (429), timeout, connection, and 5xx handling.
- **ResourceVersion-aware status merging** preserving `conditions`, `lastTransitionTime`, timestamps, attempts, and monotonic `observedGeneration`.
- **Stale-state repair** without losing history or faking success.
- **Graceful shutdown draining** and Prometheus reliability metrics (`OperatorMetrics`).

## New & Updated Files

- `src/workloadpilot/domain/models.py` & `__init__.py` — `StatusCondition` and optional `WorkflowStatus.conditions`
- `src/workloadpilot/observability/metrics.py` — `OperatorMetrics` Prometheus collectors
- `src/workloadpilot/kubernetes/client.py` & `__init__.py` — typed retryable errors, `RetryConfig`, `parse_retry_after_header`, `execute_with_retry`
- `src/workloadpilot/kubernetes/status.py` — `resourceVersion`-aware patches, `make_condition`, `merge_status_conditions`, `merge_workflow_statuses`
- `src/workloadpilot/operator/recovery.py` — ownership checks, duplicate-attempt resolution, stale-state repair
- `src/workloadpilot/operator/coordination.py` — `KubernetesLeaseCoordinator`, `SingleActiveReconcilerGuard`
- `src/workloadpilot/operator/probes.py` — drain tracking, leadership, recovery, and concurrency probe fields
- `src/workloadpilot/operator/reconciler.py` — concurrency gate, recovery, ownership checks, conflict-safe merging, metrics
- `src/workloadpilot/operator/handlers.py`, `app.py`, `__init__.py` — startup recovery, graceful shutdown drain, Lease wiring
- `config/crd/batchworkflows.yaml` — `status.conditions` OpenAPI schema
- `config/rbac/role.yaml` — least-privilege `coordination.k8s.io/leases` permissions

## Running Verification

```powershell
.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check .
.\.venv\Scripts\mypy.exe src/workloadpilot
.\.venv\Scripts\mypy.exe src tests
```
