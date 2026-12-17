# M05 — Workflow & Stage State Machines, Retry & Deadlines

## 1. Purpose

M05 implements WorkloadPilot's pure-Python, deterministic execution-state and retry engine inside `src/workloadpilot/domain/`:

- `src/workloadpilot/domain/state_machine.py`: Workflow and stage phase transition tables, transition guards, `FailFast` / `ContinueIndependent` failure-policy evaluation, termination requests, and aggregate workflow status derivation.
- `src/workloadpilot/domain/retry_policy.py`: Controlled attempt startup (`begin_stage_attempt`), retry accounting (`1 + max_retries`), bounded exponential backoff with deterministic jitter, attempt duration tracking, and timezone-aware UTC deadline evaluation.

M05 contains **zero** Kubernetes API client or Kopf operator code, making every state transition and time-dependent calculation 100% unit-testable with injectable UTC clocks and random number generators.

---

## 2. State Machine Transition Tables

### Workflow Phases (`WorkflowPhase`)
Terminal phases (`TERMINAL_WORKFLOW_PHASES`): `Succeeded`, `Failed`, `Cancelled`.

- `Pending` → `Running`, `Suspended`, `Failed`, `Cancelled`
- `Running` → `Succeeded`, `Failed`, `Suspended`, `Cancelled`
- `Suspended` → `Pending`, `Running`, `Failed`, `Cancelled`
- `Succeeded`, `Failed`, `Cancelled` → `∅`

### Stage Phases (`StagePhase`)
Terminal phases (`TERMINAL_STAGE_PHASES`): `Succeeded`, `Failed`, `Skipped`.

- `Pending` → `Ready`, `WaitingApproval`, `Skipped`, `Failed`
- `Ready` → `Running` *(via `begin_stage_attempt()` only)*, `Pending`, `WaitingApproval`, `Skipped`, `Failed`
- `WaitingApproval` → `Ready`, `Skipped`, `Failed`
- `Running` → `Succeeded`, `Retrying`, `Failed` *(direct `Running -> Skipped` is forbidden)*
- `Retrying` → `Ready`, `Skipped`, `Failed`
- `Succeeded`, `Failed`, `Skipped` → `∅`

### Controlled Attempt Startup (`begin_stage_attempt`)
Direct calls to `transition_stage_phase(StagePhase.READY, StagePhase.RUNNING)` are blocked with `InvalidStateTransitionError(code="USE_BEGIN_STAGE_ATTEMPT")`. All transitions into `Running` must go through `begin_stage_attempt()`, which atomically:
1. Requires `phase == StagePhase.READY`.
2. Enforces retry budget (`attempts < 1 + effective_retry.max_retries`).
3. Enforces active workflow and stage deadlines.
4. Increments `attempts` by `1`, sets `attempt_started_at` (and `started_at` on the first attempt), and clears `attempt_finished_at`, `next_retry_at`, and `finished_at`.

---

## 3. Failure Policies (`FailFast` vs. `ContinueIndependent`)

- **`Running` stages are never marked `Skipped`.**
- **`FailFast` (`FailurePolicy.FAIL_FAST`):**
  - Stops new scheduling (`stop_scheduling=True`).
  - Skips eligible non-running stages (`Pending`, `Ready`, `WaitingApproval`, `Retrying`) with reason `"WorkflowFailFast"`.
  - Emits `StageTerminationRequest` items for any active `Running` stages and transitions the workflow to `Failed` only once `active_stages == 0`.
- **`ContinueIndependent` (`FailurePolicy.CONTINUE_INDEPENDENT`):**
  - Skips only eligible non-running transitive `dag.descendants_of(failed_stage)` with reason `"UpstreamStageFailed"`.
  - Allows unrelated branches to run to completion; transitions the workflow to `Failed` once all reachable stages settle.

---

## 4. Retry Accounting, Backoff, Jitter & Deadlines

- **Retry Budget:** Total attempts = `1 + max_retries` (from M03's `resolve_effective_retry_policy()`).
- **Bounded Exponential Backoff & Equal Jitter:**
  - `capped = min(max_backoff_seconds, backoff_seconds * (backoff_multiplier ** (attempt - 1)))`
  - With `jitter=False`: `delay = capped`.
  - With `jitter=True`: `delay = capped * (0.5 + 0.5 * rng())` (bounded in `[0.5 * capped, capped]`, never exceeding `max_backoff_seconds`).
- **Attempt Duration (`compute_attempt_duration`):**
  - Uses `attempt_started_at` and `attempt_finished_at` (persisted on attempt completion/failure and cleared on the next `begin_stage_attempt()`), while `finished_at` is reserved for terminal stage completion. Backoff waiting time in `Retrying` is never counted as attempt execution time.
- **Deadlines (`evaluate_deadlines`, `evaluate_workflow_deadline`):**
  - All timestamps must be timezone-aware UTC (naive datetimes fail with `NAIVE_DATETIME`).
  - Retries are never scheduled at or past `effective_deadline` (`RetryWouldExceedDeadline`).
  - `evaluate_workflow_deadline()` separates deadline detection, prevention of new attempts/retries, logical failure decisions, and advisory `StageTerminationRequest` generation—never claiming a running Kubernetes Job has stopped based solely on a Python state transition.

---

## 5. Persistence Across Operator Restarts

`StageStatus` ([models.py](../src/workloadpilot/domain/models.py)) and [batchworkflows.yaml](../config/crd/batchworkflows.yaml) persist optional `attemptStartedAt`, `attemptFinishedAt`, and `nextRetryAt` timestamps alongside `startedAt`, `finishedAt`, and `attempts`, enabling `evaluate_retrying_stage()`, `is_retry_backoff_elapsed()`, and deadline checks to recover deterministically after operator restarts.
