"""Unit and large-graph tests for the WorkloadPilot pure-Python DAG engine."""

from __future__ import annotations

import itertools
import time
from dataclasses import dataclass
from pathlib import Path

import pytest

from workloadpilot.domain import (
    BatchWorkflow,
    DomainValidationError,
    WorkflowDAG,
    get_ready_stages,
)


@dataclass(frozen=True)
class _StageStub:
    name: str
    depends_on: tuple[str, ...] = ()


def _extract_and_verify_cycle(
    stages: list[_StageStub],
    exc: DomainValidationError,
) -> list[str]:
    prefix = "dependency cycle detected: "
    message = str(exc)
    assert message.startswith(prefix)
    cycle = message.removeprefix(prefix).split(" -> ")
    assert len(cycle) >= 3
    assert cycle[0] == cycle[-1]

    deps_map = {stage.name: set(stage.depends_on) for stage in stages}
    for u, v in itertools.pairwise(cycle):
        assert u in deps_map[v], f"Invalid cycle edge {u} -> {v} not present in stage depends_on"
    return cycle


@pytest.mark.unit
def test_empty_workflow_rejected() -> None:
    with pytest.raises(DomainValidationError) as exc_info:
        WorkflowDAG.from_stages([])
    assert exc_info.value.code == "DAG_EMPTY_WORKFLOW"


@pytest.mark.unit
def test_single_stage_dag() -> None:
    dag = WorkflowDAG.from_stages([_StageStub("only")])
    assert dag.stage_order == ("only",)
    assert dag.roots == ("only",)
    assert dag.leaves == ("only",)
    assert dag.topological_order == ("only",)
    assert dag.execution_levels == (("only",),)
    assert dag.dependencies_of("only") == ()
    assert dag.dependents_of("only") == ()
    assert dag.ancestors_of("only") == ()
    assert dag.descendants_of("only") == ()
    assert dag.in_degree["only"] == 0


@pytest.mark.unit
def test_independent_stages_preserve_fifo_input_order() -> None:
    stages = [_StageStub("zeta"), _StageStub("alpha"), _StageStub("beta")]
    dag = WorkflowDAG.from_stages(stages)

    assert dag.roots == ("zeta", "alpha", "beta")
    assert dag.leaves == ("zeta", "alpha", "beta")
    assert dag.topological_order == ("zeta", "alpha", "beta")
    assert dag.execution_levels == (("zeta", "alpha", "beta"),)


@pytest.mark.unit
def test_linear_chain_and_diamond_graph_queries() -> None:
    chain = WorkflowDAG.from_stages(
        [
            _StageStub("s1"),
            _StageStub("s2", ("s1",)),
            _StageStub("s3", ("s2",)),
            _StageStub("s4", ("s3",)),
        ]
    )
    assert chain.topological_order == ("s1", "s2", "s3", "s4")
    assert chain.execution_levels == (("s1",), ("s2",), ("s3",), ("s4",))
    assert chain.roots == ("s1",)
    assert chain.leaves == ("s4",)
    assert chain.ancestors_of("s4") == ("s1", "s2", "s3")
    assert chain.descendants_of("s1") == ("s2", "s3", "s4")

    diamond = WorkflowDAG.from_stages(
        [
            _StageStub("extract"),
            _StageStub("branch-b", ("extract",)),
            _StageStub("branch-a", ("extract",)),
            _StageStub("join", ("branch-b", "branch-a")),
        ]
    )
    assert diamond.roots == ("extract",)
    assert diamond.leaves == ("join",)
    assert diamond.dependents_of("extract") == ("branch-b", "branch-a")
    assert diamond.dependencies_of("join") == ("branch-b", "branch-a")
    assert diamond.in_degree["join"] == 2
    assert diamond.topological_order == ("extract", "branch-b", "branch-a", "join")
    assert diamond.execution_levels == (("extract",), ("branch-b", "branch-a"), ("join",))
    assert diamond.ancestors_of("join") == ("extract", "branch-b", "branch-a")
    assert diamond.descendants_of("extract") == ("branch-b", "branch-a", "join")


@pytest.mark.unit
def test_disconnected_components_and_fifo_kahn_tie_breaking() -> None:
    # Component 1: a1 -> a2 (a1 listed first)
    # Component 2: b1 -> b2 (b1 listed second)
    # Unlocks in FIFO queue: [a1, b1] -> pop a1 (push a2) -> pop b1 (push b2) -> pop a2 -> pop b2
    stages = [
        _StageStub("a1"),
        _StageStub("b1"),
        _StageStub("a2", ("a1",)),
        _StageStub("b2", ("b1",)),
    ]
    dag = WorkflowDAG.from_stages(stages)
    assert dag.roots == ("a1", "b1")
    assert dag.leaves == ("a2", "b2")
    assert dag.topological_order == ("a1", "b1", "a2", "b2")
    assert dag.execution_levels == (("a1", "b1"), ("a2", "b2"))


@pytest.mark.unit
def test_from_example_parallel_workflow() -> None:
    repo_root = Path(__file__).resolve().parents[3]
    wf = BatchWorkflow.from_yaml(
        (repo_root / "examples" / "parallel-workflow.yaml").read_text(encoding="utf-8")
    )
    dag = WorkflowDAG.from_workflow(wf)
    assert dag.roots == ("download-dataset",)
    assert dag.leaves == ("publish-report",)
    assert dag.execution_levels == (
        ("download-dataset",),
        ("preprocess",),
        ("train-model", "feature-analysis"),
        ("evaluate",),
        ("publish-report",),
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("stages", "expected_code"),
    [
        ([_StageStub("a"), _StageStub("a")], "DAG_DUPLICATE_STAGE"),
        ([_StageStub("a", ("a",))], "DAG_SELF_DEPENDENCY"),
        ([_StageStub("a"), _StageStub("b", ("a", "a"))], "DAG_DUPLICATE_DEPENDENCY"),
        ([_StageStub("a", ("missing",))], "DAG_UNKNOWN_DEPENDENCY"),
    ],
)
def test_invalid_dependency_structures_rejected(
    stages: list[_StageStub],
    expected_code: str,
) -> None:
    with pytest.raises(DomainValidationError) as exc_info:
        WorkflowDAG.from_stages(stages)
    assert exc_info.value.code == expected_code


@pytest.mark.unit
@pytest.mark.parametrize(
    "stages",
    [
        # 2-node cycle
        [_StageStub("a", ("b",)), _StageStub("b", ("a",))],
        # 3-node cycle listed out of order
        [_StageStub("x", ("z",)), _StageStub("y", ("x",)), _StageStub("z", ("y",))],
        # Valid root feeding a downstream cycle plus a trailing sink node listed first
        [
            _StageStub("sink", ("c",)),
            _StageStub("root"),
            _StageStub("a", ("root", "c")),
            _StageStub("b", ("a",)),
            _StageStub("c", ("b",)),
        ],
        # Disconnected valid component + separate cyclic component
        [
            _StageStub("ok-1"),
            _StageStub("ok-2", ("ok-1",)),
            _StageStub("cyc-1", ("cyc-2",)),
            _StageStub("cyc-2", ("cyc-1",)),
        ],
    ],
)
def test_cycle_detection_and_edge_verified_paths(stages: list[_StageStub]) -> None:
    with pytest.raises(DomainValidationError) as exc_info:
        WorkflowDAG.from_stages(stages)
    assert exc_info.value.code == "DAG_CYCLE_DETECTED"
    _extract_and_verify_cycle(stages, exc_info.value)


@pytest.mark.unit
def test_deep_cycle_iterative_reconstruction_avoids_recursion_limit() -> None:
    # 2,000-node cycle exceeds Python's default 1,000-frame recursion limit.
    n = 2000
    stages = [_StageStub("s-0", (f"s-{n - 1}",))]
    stages.extend(_StageStub(f"s-{i}", (f"s-{i - 1}",)) for i in range(1, n))

    with pytest.raises(DomainValidationError) as exc_info:
        WorkflowDAG.from_stages(stages)
    assert exc_info.value.code == "DAG_CYCLE_DETECTED"
    cycle = _extract_and_verify_cycle(stages, exc_info.value)
    assert len(cycle) == n + 1


@pytest.mark.unit
def test_dag_immutability_and_unknown_stage_queries() -> None:
    dag = WorkflowDAG.from_stages([_StageStub("a"), _StageStub("b", ("a",))])

    with pytest.raises(AttributeError):
        dag.roots = ("b",)  # type: ignore[misc]
    with pytest.raises(TypeError):
        dag.dependencies["a"] = ("b",)  # type: ignore[index]
    with pytest.raises(TypeError):
        dag.dependents["a"] = ("c",)  # type: ignore[index]
    with pytest.raises(TypeError):
        dag.in_degree["a"] = 99  # type: ignore[index]

    for fn in (dag.dependencies_of, dag.dependents_of, dag.ancestors_of, dag.descendants_of):
        with pytest.raises(DomainValidationError) as exc_info:
            fn("nonexistent")
        assert exc_info.value.code == "DAG_UNKNOWN_STAGE"


@pytest.mark.unit
def test_ready_stages_completed_and_pending_semantics_and_unknown_rejection() -> None:
    dag = WorkflowDAG.from_stages(
        [
            _StageStub("extract"),
            _StageStub("branch-1", ("extract",)),
            _StageStub("branch-2", ("extract",)),
            _StageStub("join", ("branch-1", "branch-2")),
            _StageStub("independent"),
        ]
    )

    # Initially only roots in `pending` are ready (preserving workflow order)
    assert dag.ready_stages(
        completed=set(),
        pending={"extract", "branch-1", "branch-2", "join", "independent"},
    ) == ("extract", "independent")

    # After extract completes, both branches become ready; independent stays ready if still pending
    assert get_ready_stages(
        dag,
        completed={"extract"},
        pending={"branch-1", "branch-2", "join", "independent"},
    ) == ("branch-1", "branch-2", "independent")

    # Only branch-1 complete -> join is NOT ready yet
    assert dag.ready_stages(
        completed={"extract", "branch-1"},
        pending={"branch-2", "join"},
    ) == ("branch-2",)

    # Both branches complete -> join is ready
    assert dag.ready_stages(
        completed={"extract", "branch-1", "branch-2"},
        pending={"join"},
    ) == ("join",)

    # Reject unknown stage names in either `completed` or `pending`
    with pytest.raises(DomainValidationError) as exc_completed:
        dag.ready_stages(completed={"ghost"}, pending={"extract"})
    assert exc_completed.value.code == "DAG_UNKNOWN_STAGE"

    with pytest.raises(DomainValidationError) as exc_pending:
        dag.ready_stages(completed=set(), pending={"ghost"})
    assert exc_pending.value.code == "DAG_UNKNOWN_STAGE"


@pytest.mark.unit
def test_large_graph_correctness_and_linear_efficiency() -> None:
    def build_layered_dag(layers: int, width: int) -> list[_StageStub]:
        stages: list[_StageStub] = []
        prev_layer: tuple[str, ...] = ()
        for layer in range(layers):
            current_layer: list[str] = []
            for idx in range(width):
                name = f"l{layer}-s{idx}"
                # Connect each node to up to 2 predecessors in the previous layer
                deps = (
                    (prev_layer[idx], prev_layer[(idx + 1) % width])
                    if prev_layer and width > 1
                    else prev_layer
                )
                stages.append(_StageStub(name, deps))
                current_layer.append(name)
            prev_layer = tuple(current_layer)
        return stages

    small_stages = build_layered_dag(layers=100, width=10)  # 1,000 nodes, ~1,980 edges
    large_stages = build_layered_dag(layers=500, width=10)  # 5,000 nodes, ~9,980 edges

    t0 = time.perf_counter()
    small_dag = WorkflowDAG.from_stages(small_stages)
    t_small = time.perf_counter() - t0

    t1 = time.perf_counter()
    large_dag = WorkflowDAG.from_stages(large_stages)
    t_large = time.perf_counter() - t1

    assert len(small_dag.topological_order) == 1000
    assert len(large_dag.topological_order) == 5000
    assert len(large_dag.execution_levels) == 500

    # Verify topological invariant: every dependency appears before its dependent
    pos = {name: i for i, name in enumerate(large_dag.topological_order)}
    for stage in large_stages:
        for dep in stage.depends_on:
            assert pos[dep] < pos[stage.name]

    # Verify readiness on large graph
    ready_layer_1 = large_dag.ready_stages(
        completed=set(large_dag.execution_levels[0]),
        pending=set(large_dag.stage_order) - set(large_dag.execution_levels[0]),
    )
    assert ready_layer_1 == large_dag.execution_levels[1]

    # Non-brittle algorithmic efficiency check: 5x graph size must not explode quadratically (25x).
    # Allow generous margin for CI/OS jitter while still catching O(V^2) regressions.
    assert t_large < max(t_small * 20, 0.5)
