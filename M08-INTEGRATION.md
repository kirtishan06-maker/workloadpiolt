# M08 Integration Notes

## Branch & Git State

M08 was implemented on top of the checked-out working tree (`milestone/m07-kopf-operator` at commit `1369457`), because `main` did not yet contain M07 (`1369457`). No commits, merges, or pushes were executed.

## Integration Checklist

1. **Apply updated CRD** (`config/crd/batchworkflows.yaml`) so `status.conditions` is accepted by the API server.
2. **Apply updated RBAC** (`config/rbac/role.yaml`) to grant `coordination.k8s.io/leases` (`get`, `create`, `update`, `patch`).
3. **Configure concurrency & coordination** via environment variables / ConfigMap:
   - `WORKLOADPILOT_OPERATOR_MAX_CONCURRENT_WORKFLOWS` (default: `10`)
   - `WORKLOADPILOT_OPERATOR_LEADER_ELECTION_ENABLED` (`true` required for `replicas > 1`)
   - `WORKLOADPILOT_OPERATOR_PEERING_NAME` (used as Lease name)
4. **Readiness probe** (`/readyz`) now reports:
   - `recoveryCompleted`, `leader`, `coordinationMode`, `inFlightReconciles`, `runningWorkflows`, `queuedWorkflows`, `lastRecoveryAt`.
5. **Backward compatibility**:
   - `WorkflowStatus.conditions` defaults to `[]` and is omitted from `.status` patches when empty.
   - All existing M00–M07 public APIs, enums, domain validation, DAG engine, state machine, and Job builder remain intact.
6. **Before merging M08**:
   - Verify M07 is merged to `main` (or branch M08 cleanly from updated `main`).
   - Run full `pytest`, `ruff check`, `ruff format --check`, and `mypy`.
   - Validate in a real `kind` cluster once Docker, `kubectl`, and `kind` are available.
