# M04 — Pure-Python DAG Engine & Dependency Analysis

## 1. Purpose

M04 implements WorkloadPilot's pure-Python, Kubernetes-independent **Directed Acyclic Graph (DAG) Engine** in `src/workloadpilot/domain/dag.py`.

It transforms validated `BatchWorkflow` stages into an immutable dependency graph, computes a deterministic topological execution order via **FIFO Kahn's algorithm**, groups stages into parallel **execution levels**, reconstructs exact **cycle paths iteratively**, and answers dependency-only **readiness queries**.

---

## 2. Graph Representation & Immutability

`WorkflowDAG.from_stages(stages)` / `WorkflowDAG.from_workflow(workflow)` reuses M03's `validate_stage_references(stages)` (rejecting empty stage lists, duplicate stage names, self-dependencies, duplicate dependencies, and unknown dependencies) and builds:

- `stage_order: tuple[str, ...]` — stage names in workflow input order
- `dependencies: MappingProxyType[str, tuple[str, ...]]` — reverse adjacency (upstream prerequisites per stage)
- `dependents: MappingProxyType[str, tuple[str, ...]]` — forward adjacency (downstream stages per stage)
- `in_degree: MappingProxyType[str, int]` — count of upstream dependencies per stage
- `roots: tuple[str, ...]` — stages with `in_degree == 0`
- `leaves: tuple[str, ...]` — stages with zero downstream dependents
- `topological_order: tuple[str, ...]` — deterministic FIFO Kahn order
- `execution_levels: tuple[tuple[str, ...], ...]` — wave-by-wave dependency grouping

Every exposed sequence (`tuple`) and mapping (`MappingProxyType`) on the frozen dataclass is immutable to callers.

### Graph Queries
- `dependencies_of(stage_name)` and `dependents_of(stage_name)`
- `ancestors_of(stage_name)` and `descendants_of(stage_name)` — computed iteratively using `collections.deque` (zero recursion) and returned in deterministic workflow input order
- Unknown stage names raise `DomainValidationError(..., code="DAG_UNKNOWN_STAGE")`.

---

## 3. FIFO Kahn's Algorithm & Determinism Guarantee (`O(V + E)`)

`WorkflowDAG` uses `collections.deque` for **FIFO Kahn topological sorting**:

1. Initial zero-in-degree roots are enqueued in their exact workflow input order (`stage_order`).
2. Each adjacency list `dependents[u]` preserves the order in which downstream stages appear in `stages`.
3. As nodes are popped via `queue.popleft()`, newly unlocked downstream stages (`remaining_in_degree[v] == 0`) are appended with `queue.append(v)` in deterministic adjacency order.

**Complexity:** `O(V + E)` time and `O(V + E)` space for graph construction, Kahn's algorithm, and execution-level bucketing.

---

## 4. Iterative Cycle Detection & Path Reconstruction

If Kahn's algorithm terminates with `len(topological_order) < len(stage_order)`, at least one cycle exists among the remaining nodes where `remaining_in_degree > 0`.

To avoid Python recursion limits on deep graphs:
- Starting from the first unvisited node in `stage_order`, `_reconstruct_cycle_path()` walks **upstream** through unvisited `dependencies` in an explicit `while` loop until a node repeats on the active path.
- Because every node with `remaining_in_degree > 0` is guaranteed to have at least one unvisited upstream dependency, the walk never hits a dead end.
- Slicing from the repeated node and reversing yields the exact forward directed cycle `u -> ... -> u` matching real graph edges, raised as `DomainValidationError("dependency cycle detected: ...", code="DAG_CYCLE_DETECTED")`.

---

## 5. Basic Dependency-Readiness Calculation

`WorkflowDAG.ready_stages(completed=..., pending=...)` (and `get_ready_stages(dag, completed=..., pending=...)`) determines which stages have all dependency prerequisites satisfied:

- Validates every stage name in `completed` and `pending` against the DAG (raising `DAG_UNKNOWN_STAGE` on unknown names).
- Returns every stage in `stage_order` such that `stage in pending` and `all(dep in completed for dep in dependencies[stage])`.

---

## 6. Validator Integration

`validate_workflow()` (and consequently `validate_workflow_dict()` / `validate_workflow_yaml()`) calls `WorkflowDAG.from_stages(workflow.spec.stages)` once and converts any `DomainValidationError` (such as `DAG_CYCLE_DETECTED`) into a structured `ValidationIssue(code=exc.code, severity=ERROR, field_path="spec.stages", message=str(exc))` alongside all other independent errors and warnings.

---

## 7. Deferred to M05+ (Out of Scope for M04)

- Workflow and stage state-machine transition rules (`state_machine.py`)
- Retry scheduling, exponential backoff, jitter, and deadlines (`retry_policy.py`)
- Concurrency-limit enforcement (`maxParallelStages`), `RUNNING`/`RETRYING` slot accounting, and failure pruning (`FailFast` / `ContinueIndependent`)
- Kubernetes Job building and Kopf operator reconciliation
