"""Pure-Python Directed Acyclic Graph (DAG) and dependency analysis engine.

All graph construction, topological sorting (FIFO Kahn's algorithm), execution-level
grouping, cycle detection, and readiness queries run in O(V + E) time and space
with immutable caller-facing structures and deterministic input-order preservation.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from types import MappingProxyType

from workloadpilot.domain.models import BatchWorkflow
from workloadpilot.domain.validation import (
    DomainValidationError,
    StageLike,
    validate_stage_references,
)


def _reconstruct_cycle_path(
    *,
    stage_order: tuple[str, ...],
    dependencies: Mapping[str, tuple[str, ...]],
    remaining_in_degree: dict[str, int],
) -> tuple[str, ...]:
    """Iteratively reconstruct an exact directed cycle path (u -> ... -> u).

    After Kahn's algorithm halts with unvisited nodes (remaining_in_degree > 0),
    every remaining node is guaranteed to have at least one unvisited upstream
    dependency. Walking upstream iteratively avoids recursion-depth limits and
    cannot hit dead ends; reversing the closed loop yields forward edge order.
    """
    start = next(name for name in stage_order if remaining_in_degree[name] > 0)
    path: list[str] = []
    pos_in_path: dict[str, int] = {}
    current: str | None = start

    while current is not None and current not in pos_in_path:
        pos_in_path[current] = len(path)
        path.append(current)
        next_dep: str | None = None
        for dep in dependencies[current]:
            if remaining_in_degree[dep] > 0:
                next_dep = dep
                break
        current = next_dep

    if current is None:  # pragma: no cover - defensive invariant guard
        raise DomainValidationError(
            "dependency cycle detected in workflow stages",
            code="DAG_CYCLE_DETECTED",
        )

    cycle_start = pos_in_path[current]
    reverse_cycle = [*path[cycle_start:], current]
    return tuple(reversed(reverse_cycle))


def _kahn_topological_sort_and_levels(
    *,
    stage_order: tuple[str, ...],
    dependents: Mapping[str, tuple[str, ...]],
    dependencies: Mapping[str, tuple[str, ...]],
    in_degree: Mapping[str, int],
) -> tuple[tuple[str, ...], tuple[tuple[str, ...], ...]]:
    """Compute deterministic FIFO Kahn topological order and dependency waves in O(V + E)."""
    remaining_in_degree = dict(in_degree)
    queue: deque[str] = deque(name for name in stage_order if remaining_in_degree[name] == 0)
    node_level: dict[str, int] = dict.fromkeys(queue, 0)
    topo_order: list[str] = []

    while queue:
        current = queue.popleft()
        topo_order.append(current)
        next_level = node_level[current] + 1
        for dependent in dependents[current]:
            if next_level > node_level.get(dependent, 0):
                node_level[dependent] = next_level
            remaining_in_degree[dependent] -= 1
            if remaining_in_degree[dependent] == 0:
                queue.append(dependent)

    if len(topo_order) != len(stage_order):
        cycle_path = _reconstruct_cycle_path(
            stage_order=stage_order,
            dependencies=dependencies,
            remaining_in_degree=remaining_in_degree,
        )
        rendered = " -> ".join(cycle_path)
        raise DomainValidationError(
            f"dependency cycle detected: {rendered}",
            code="DAG_CYCLE_DETECTED",
        )

    max_level = max(node_level.values(), default=-1)
    level_buckets: list[list[str]] = [[] for _ in range(max_level + 1)]
    for name in stage_order:
        level_buckets[node_level[name]].append(name)

    return tuple(topo_order), tuple(tuple(bucket) for bucket in level_buckets)


@dataclass(frozen=True, slots=True)
class WorkflowDAG:
    """Immutable, validated Directed Acyclic Graph for a workflow's stages.

    Guarantees:
    - All caller-facing sequences and mappings are immutable (`tuple` / `MappingProxyType`).
    - `stage_order`, `roots`, `leaves`, `dependencies`, `dependents`, and `execution_levels`
      preserve the deterministic stage/dependency order from the input workflow.
    - `topological_order` uses deterministic FIFO Kahn's algorithm in O(V + E) time.
    """

    stage_order: tuple[str, ...]
    dependencies: Mapping[str, tuple[str, ...]]
    dependents: Mapping[str, tuple[str, ...]]
    in_degree: Mapping[str, int]
    roots: tuple[str, ...]
    leaves: tuple[str, ...]
    topological_order: tuple[str, ...]
    execution_levels: tuple[tuple[str, ...], ...]
    _stage_index: Mapping[str, int]

    @classmethod
    def from_stages(cls, stages: Sequence[StageLike]) -> WorkflowDAG:
        """Build and validate a WorkflowDAG from a sequence of StageLike objects in O(V + E)."""
        validate_stage_references(stages)

        stage_order = tuple(stage.name for stage in stages)
        stage_index = {name: idx for idx, name in enumerate(stage_order)}
        dependencies_mut: dict[str, tuple[str, ...]] = {}
        dependents_mut: dict[str, list[str]] = {name: [] for name in stage_order}
        in_degree_mut: dict[str, int] = {}

        for stage in stages:
            deps = tuple(stage.depends_on)
            dependencies_mut[stage.name] = deps
            in_degree_mut[stage.name] = len(deps)
            for dep in deps:
                dependents_mut[dep].append(stage.name)

        dependents_frozen = {name: tuple(children) for name, children in dependents_mut.items()}
        roots = tuple(name for name in stage_order if in_degree_mut[name] == 0)
        leaves = tuple(name for name in stage_order if not dependents_frozen[name])

        dependencies_proxy = MappingProxyType(dependencies_mut)
        dependents_proxy = MappingProxyType(dependents_frozen)
        in_degree_proxy = MappingProxyType(in_degree_mut)

        topo_order, levels = _kahn_topological_sort_and_levels(
            stage_order=stage_order,
            dependents=dependents_proxy,
            dependencies=dependencies_proxy,
            in_degree=in_degree_proxy,
        )

        return cls(
            stage_order=stage_order,
            dependencies=dependencies_proxy,
            dependents=dependents_proxy,
            in_degree=in_degree_proxy,
            roots=roots,
            leaves=leaves,
            topological_order=topo_order,
            execution_levels=levels,
            _stage_index=MappingProxyType(stage_index),
        )

    @classmethod
    def from_workflow(cls, workflow: BatchWorkflow) -> WorkflowDAG:
        """Build and validate a WorkflowDAG from a BatchWorkflow resource."""
        return cls.from_stages(workflow.spec.stages)

    def _require_known_stage(self, stage_name: str) -> None:
        if stage_name not in self._stage_index:
            raise DomainValidationError(
                f"unknown stage '{stage_name}' in DAG query",
                code="DAG_UNKNOWN_STAGE",
            )

    def dependencies_of(self, stage_name: str) -> tuple[str, ...]:
        """Return direct upstream dependencies of `stage_name` in input order."""
        self._require_known_stage(stage_name)
        return self.dependencies[stage_name]

    def dependents_of(self, stage_name: str) -> tuple[str, ...]:
        """Return direct downstream dependents of `stage_name` in input order."""
        self._require_known_stage(stage_name)
        return self.dependents[stage_name]

    def _reachable_from(
        self,
        stage_name: str,
        adjacency: Mapping[str, tuple[str, ...]],
    ) -> tuple[str, ...]:
        """Iteratively compute all reachable nodes in deterministic workflow order."""
        self._require_known_stage(stage_name)
        visited: set[str] = set()
        queue: deque[str] = deque(adjacency[stage_name])
        while queue:
            current = queue.popleft()
            if current in visited:
                continue
            visited.add(current)
            for neighbor in adjacency[current]:
                if neighbor not in visited:
                    queue.append(neighbor)
        return tuple(name for name in self.stage_order if name in visited)

    def ancestors_of(self, stage_name: str) -> tuple[str, ...]:
        """Return all transitive upstream dependencies of `stage_name` in workflow order."""
        return self._reachable_from(stage_name, self.dependencies)

    def descendants_of(self, stage_name: str) -> tuple[str, ...]:
        """Return all transitive downstream dependents of `stage_name` in workflow order."""
        return self._reachable_from(stage_name, self.dependents)

    def ready_stages(
        self,
        *,
        completed: AbstractSet[str],
        pending: AbstractSet[str],
    ) -> tuple[str, ...]:
        """Return pending stages whose dependencies are all in `completed`, in workflow order."""
        for name in sorted(completed):
            self._require_known_stage(name)
        for name in sorted(pending):
            self._require_known_stage(name)

        return tuple(
            name
            for name in self.stage_order
            if name in pending and all(dep in completed for dep in self.dependencies[name])
        )


def get_ready_stages(
    dag: WorkflowDAG,
    *,
    completed: AbstractSet[str],
    pending: AbstractSet[str],
) -> tuple[str, ...]:
    """Functional wrapper for `WorkflowDAG.ready_stages`."""
    return dag.ready_stages(completed=completed, pending=pending)


__all__ = [
    "WorkflowDAG",
    "get_ready_stages",
]
