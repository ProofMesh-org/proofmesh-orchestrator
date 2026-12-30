"""Compiler lowering arbitrary mathematical DAGs into PM-compliant <=8-child / <=32-dep trees."""

from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, field
import math
from typing import Any

PM_MAX_REPLAN_CHILDREN = 8   # `pm-service/src/planner/mod.rs:703`
PM_MAX_DEPENDS_ON = 32       # `pm-service/src/mcp/child_specs.rs:76`


@dataclass(frozen=True)
class LogicalNode:
    """A mathematical goal in the unconstrained upstream theorem DAG."""

    node_id: str
    proposition: str
    deps: tuple[str, ...] = ()
    is_root: bool = False


@dataclass(frozen=True)
class LogicalDag:
    module_name: str
    nodes: tuple[LogicalNode, ...]
    allowed_imports: tuple[str, ...] = ()

    def validate_and_toposort(self) -> tuple[LogicalNode, list[LogicalNode]]:
        """Validate acyclicity, root uniqueness, no self-edges, and full reachability."""
        if "." not in self.module_name:
            raise ValueError(f"module_name must contain a dot for pm-host, got {self.module_name!r}")
        if not self.nodes:
            raise ValueError("empty DAG")

        by_id: dict[str, LogicalNode] = {}
        roots: list[LogicalNode] = []
        for node in self.nodes:
            if not node.node_id or node.node_id in by_id:
                raise ValueError(f"empty or duplicate node_id: {node.node_id!r}")
            if len(set(node.deps)) != len(node.deps):
                raise ValueError(f"duplicate dependency on {node.node_id}")
            if node.node_id in node.deps:
                raise ValueError(f"self-dependency forbidden on {node.node_id}")
            by_id[node.node_id] = node
            if node.is_root:
                roots.append(node)

        if len(roots) != 1:
            raise ValueError(f"expected exactly 1 root node, found {len(roots)}")
        root = roots[0]

        for node in self.nodes:
            for dep in node.deps:
                if dep not in by_id:
                    raise ValueError(f"node {node.node_id} depends on unknown node {dep}")

        # Reachability from root backwards along `deps`
        reachable: set[str] = {root.node_id}
        stack = [root.node_id]
        while stack:
            cur = stack.pop()
            for dep in by_id[cur].deps:
                if dep not in reachable:
                    reachable.add(dep)
                    stack.append(dep)
        orphans = set(by_id) - reachable
        if orphans:
            raise ValueError(f"unreachable nodes not contributing to root: {sorted(orphans)}")

        # Kahn's topological sort (dependencies strictly before consumers)
        in_degree: dict[str, int] = {nid: len(n.deps) for nid, n in by_id.items()}
        dependents: dict[str, list[str]] = {nid: [] for nid in by_id}
        for node in self.nodes:
            for dep in node.deps:
                dependents[dep].append(node.node_id)

        ready = deque(sorted(nid for nid, deg in in_degree.items() if deg == 0))
        topo: list[LogicalNode] = []
        while ready:
            nid = ready.popleft()
            topo.append(by_id[nid])
            for nxt in sorted(dependents[nid]):
                in_degree[nxt] -= 1
                if in_degree[nxt] == 0:
                    ready.append(nxt)

        if len(topo) != len(by_id):
            raise ValueError("cycle detected in logical DAG")
        if topo[-1].node_id != root.node_id:
            raise ValueError("root node cannot be a prerequisite of another node")
        return root, topo


@dataclass(frozen=True)
class CompiledChildSpec:
    logical_id: str
    kind: str  # 'domain_hub' | 'fanin_agg' | 'leaf'
    proposition: str
    depends_on: tuple[str, ...]
    auto_proof: str | None = None


@dataclass(frozen=True)
class ReplanStep:
    target_logical_id: str
    children: tuple[CompiledChildSpec, ...]
    glue_proof: str


@dataclass(frozen=True)
class CompiledPlan:
    module_name: str
    root_logical_id: str
    root_proposition: str
    allowed_imports: tuple[str, ...]
    max_fanout: int
    max_fanin: int
    replan_steps: tuple[ReplanStep, ...]
    logical_edge_count: int
    synthetic_fanin_nodes: int
    synthetic_hub_nodes: int
    parent_map: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _conjunction_prop(props: list[str]) -> str:
    if len(props) == 1:
        return f"({props[0]})"
    return " ∧ ".join(f"({p})" for p in props)


def _conjunction_intro_term(binders: list[str]) -> str:
    if len(binders) == 1:
        return binders[0]
    expr = binders[-1]
    for b in reversed(binders[:-1]):
        expr = f"And.intro {b} ({expr})"
    return f"exact {expr}"


def compile_dag(
    dag: LogicalDag,
    *,
    max_fanout: int = PM_MAX_REPLAN_CHILDREN,
    max_fanin: int = PM_MAX_DEPENDS_ON,
) -> CompiledPlan:
    """Compile an unconstrained LogicalDag into a PM-valid single-root replan sequence.

    Guarantees:
    1. Root task starts as a single root node (`manage_task(action='create')`).
    2. Every `ReplanStep` has `1 <= len(children) <= max_fanout` (default 8) and targets
       each internal node at most once (`replan_count == 1 < 5`).
    3. Every `CompiledChildSpec` has `len(depends_on) <= max_fanin` (default 32); high fan-in
       nodes receive deterministic multi-level conjunction aggregator nodes with zero dropped edges.
    """
    if not (2 <= max_fanout <= PM_MAX_REPLAN_CHILDREN):
        raise ValueError(f"max_fanout must be in 2..={PM_MAX_REPLAN_CHILDREN}")
    if not (2 <= max_fanin <= PM_MAX_DEPENDS_ON):
        raise ValueError(f"max_fanin must be in 2..={PM_MAX_DEPENDS_ON}")

    root, topo = dag.validate_and_toposort()
    prop_by_id: dict[str, str] = {n.node_id: n.proposition for n in topo}
    edge_count = sum(len(n.deps) for n in topo)

    # Step 1: Fold any node's `deps` exceeding `max_fanin` into synthetic conjunction aggregators
    ordered_children: list[CompiledChildSpec] = []
    synthetic_fanin = 0

    def fold_deps(owner_id: str, raw_deps: tuple[str, ...]) -> tuple[str, ...]:
        nonlocal synthetic_fanin
        current = list(raw_deps)
        level = 0
        while len(current) > max_fanin:
            next_level: list[str] = []
            for chunk_idx in range(0, len(current), max_fanin):
                chunk = current[chunk_idx : chunk_idx + max_fanin]
                if len(chunk) == 1:
                    next_level.append(chunk[0])
                    continue
                synthetic_fanin += 1
                agg_id = f"__agg_{owner_id}_L{level}_{chunk_idx // max_fanin}"
                agg_prop = _conjunction_prop([prop_by_id[d] for d in chunk])
                prop_by_id[agg_id] = agg_prop
                binders = [f"h_{i}" for i in range(len(chunk))]
                ordered_children.append(
                    CompiledChildSpec(
                        logical_id=agg_id,
                        kind="fanin_agg",
                        proposition=agg_prop,
                        depends_on=tuple(chunk),
                        auto_proof=_conjunction_intro_term(binders),
                    )
                )
                next_level.append(agg_id)
            current = next_level
            level += 1
        return tuple(current)

    for node in topo:
        if node.node_id == root.node_id:
            continue
        folded = fold_deps(node.node_id, node.deps)
        ordered_children.append(
            CompiledChildSpec(
                logical_id=node.node_id,
                kind="leaf",
                proposition=node.proposition,
                depends_on=folded,
                auto_proof=None,
            )
        )

    root_folded_deps = fold_deps(root.node_id, root.deps)
    if not ordered_children:
        return CompiledPlan(
            module_name=dag.module_name,
            root_logical_id=root.node_id,
            root_proposition=root.proposition,
            allowed_imports=dag.allowed_imports,
            max_fanout=max_fanout,
            max_fanin=max_fanin,
            replan_steps=(),
            logical_edge_count=edge_count,
            synthetic_fanin_nodes=0,
            synthetic_hub_nodes=0,
            parent_map={},
        )

    # Step 2: Balance `ordered_children` into a <= max_fanout domain-hub tree under `root`
    # while preserving topological order so upstream leaves materialize before downstream siblings.
    replan_steps: list[ReplanStep] = []
    parent_map: dict[str, str] = {}
    synthetic_hubs = 0

    def build_hub_layers(items: list[CompiledChildSpec]) -> list[CompiledChildSpec]:
        nonlocal synthetic_hubs
        layer_idx = 0
        current = items
        layers: list[list[ReplanStep]] = []
        while len(current) > max_fanout:
            pending_steps: list[ReplanStep] = []
            num_groups = math.ceil(len(current) / max_fanout)
            next_layer: list[CompiledChildSpec] = []
            for g in range(num_groups):
                group = current[g * max_fanout : (g + 1) * max_fanout]
                synthetic_hubs += 1
                hub_id = f"__hub_L{layer_idx}_{g}"
                hub_prop = _conjunction_prop([c.proposition for c in group])
                prop_by_id[hub_id] = hub_prop
                for child in group:
                    parent_map[child.logical_id] = hub_id
                pending_steps.append(
                    ReplanStep(
                        target_logical_id=hub_id,
                        children=tuple(group),
                        glue_proof=_conjunction_intro_term([f"c_{i}" for i in range(len(group))]),
                    )
                )
                next_layer.append(
                    CompiledChildSpec(
                        logical_id=hub_id,
                        kind="domain_hub",
                        proposition=hub_prop,
                        depends_on=(),
                        auto_proof=None,
                    )
                )
            layers.append(pending_steps)
            current = next_layer
            layer_idx += 1

        for top_child in current:
            parent_map[top_child.logical_id] = root.node_id
        root_glue = f"-- discharge root via top-level obligations (direct root deps: {list(root_folded_deps)})"
        replan_steps.append(
            ReplanStep(
                target_logical_id=root.node_id,
                children=tuple(current),
                glue_proof=root_glue,
            )
        )
        # Parents first, but keep the topological order of sibling groups.
        for layer in reversed(layers):
            replan_steps.extend(layer)
        return current

    build_hub_layers(ordered_children)
    return CompiledPlan(
        module_name=dag.module_name,
        root_logical_id=root.node_id,
        root_proposition=root.proposition,
        allowed_imports=dag.allowed_imports,
        max_fanout=max_fanout,
        max_fanin=max_fanin,
        replan_steps=tuple(replan_steps),
        logical_edge_count=edge_count,
        synthetic_fanin_nodes=synthetic_fanin,
        synthetic_hub_nodes=synthetic_hubs,
        parent_map=parent_map,
    )
