from __future__ import annotations

from collections import Counter
import unittest

from proofmesh_orchestrator.graph import (
    LogicalDag,
    LogicalNode,
    compile_dag,
)


class GraphCompilerTests(unittest.TestCase):
    def test_high_fanin_and_high_fanout_obey_pm_bounds(self) -> None:
        # 100 prerequisites feeding one subgoal (>32 fan-in AND >8 fan-out)
        leaves = [LogicalNode(f"lem_{i:03d}", f"P_{i}") for i in range(100)]
        mid = LogicalNode("mid_goal", "MidProp", deps=tuple(n.node_id for n in leaves))
        root = LogicalNode("bsd_root", "RootProp", deps=("mid_goal",), is_root=True)
        dag = LogicalDag(module_name="BSD.HighFanin", nodes=tuple(leaves) + (mid, root))

        plan = compile_dag(dag)
        self.assertEqual(plan.logical_edge_count, 101)
        self.assertGreater(plan.synthetic_fanin_nodes, 0)
        self.assertGreater(plan.synthetic_hub_nodes, 0)

        replan_counts = Counter(step.target_logical_id for step in plan.replan_steps)
        # Every target node is replanned at most once (< 5 hard limit in pm-data)
        self.assertTrue(all(c == 1 for c in replan_counts.values()))

        materialized: set[str] = {plan.root_logical_id}
        all_leaves_seen: set[str] = set()
        for step in plan.replan_steps:
            # Parent hub must already exist in PM before being replanned!
            self.assertIn(step.target_logical_id, materialized)
            self.assertTrue(1 <= len(step.children) <= 8)
            for child in step.children:
                self.assertLessEqual(len(child.depends_on), 32)
                self.assertLessEqual(set(child.depends_on), materialized)
                materialized.add(child.logical_id)
                if child.kind == "leaf":
                    all_leaves_seen.add(child.logical_id)

        expected_leaves = {f"lem_{i:03d}" for i in range(100)} | {"mid_goal"}
        self.assertEqual(all_leaves_seen, expected_leaves)

    def test_serial_chain_preserves_order_across_sibling_groups(self) -> None:
        for length, fanout in [(9, 8), (70, 8), (378, 8), (33, 2)]:
            with self.subTest(length=length, fanout=fanout):
                leaves = [
                    LogicalNode(f"step{i}", "True", (f"step{i - 1}",) if i else ())
                    for i in range(length)
                ]
                root = LogicalNode("root", "True", (leaves[-1].node_id,), is_root=True)
                plan = compile_dag(LogicalDag("Tests.Chain", (*leaves, root)), max_fanout=fanout)
                emitted = [
                    child.logical_id
                    for step in plan.replan_steps
                    for child in step.children
                    if child.kind == "leaf"
                ]
                self.assertEqual(emitted, [node.node_id for node in leaves])

    def test_rejects_cycles_self_deps_orphans_and_undotted_module(self) -> None:
        with self.assertRaisesRegex(ValueError, "dot"):
            LogicalDag("UndottedModule", (LogicalNode("r", "True", is_root=True),)).validate_and_toposort()

        with self.assertRaisesRegex(ValueError, "self-dependency"):
            LogicalDag(
                "A.B",
                (LogicalNode("r", "True", deps=("r",), is_root=True),),
            ).validate_and_toposort()

        with self.assertRaisesRegex(ValueError, "unreachable"):
            LogicalDag(
                "A.B",
                (
                    LogicalNode("orphan", "True"),
                    LogicalNode("r", "True", is_root=True),
                ),
            ).validate_and_toposort()

        with self.assertRaisesRegex(ValueError, "cycle"):
            LogicalDag(
                "A.B",
                (
                    LogicalNode("a", "A", deps=("b",)),
                    LogicalNode("b", "B", deps=("a",)),
                    LogicalNode("r", "R", deps=("a",), is_root=True),
                ),
            ).validate_and_toposort()


if __name__ == "__main__":
    unittest.main()
