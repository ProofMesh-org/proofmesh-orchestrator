from __future__ import annotations

from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest

from proofmesh_orchestrator.cascade import (
    compute_cascade_impact,
    lower_chain_to_parallel_implications,
)
from proofmesh_orchestrator.graph import LogicalDag, LogicalNode
from proofmesh_orchestrator.store import DraftStubStore, FormalLedgerStore


class CascadeAndStoreTests(unittest.TestCase):
    def test_378_layer_chain_lowers_to_zero_dep_parallel_leaves(self) -> None:
        layers = [(f"H{i}", f"LayerProp_{i}") for i in range(379)]  # 378 transitions
        lowered = lower_chain_to_parallel_implications(
            module_name="BSD.Chain378",
            chain_layers=layers,
        )
        self.assertEqual(lowered.original_depth, 378)
        self.assertEqual(lowered.parallel_leaf_count, 379)
        self.assertEqual(lowered.glue_tree_depth, 3)  # ceil(log_8(379)) == 3

        leaf_specs = [
            child
            for step in lowered.compiled_plan.replan_steps
            for child in step.children
            if child.kind == "leaf"
        ]
        self.assertEqual(len(leaf_specs), 379)
        # Crucial property: ZERO inter-leaf depends_on so all 379 leaves are OPEN at t=0
        for spec in leaf_specs:
            self.assertEqual(spec.depends_on, ())

    def test_consecutive_three_proof_vs_statement_cascade(self) -> None:
        dag = LogicalDag(
            module_name="Pilot.Consecutive",
            nodes=(
                LogicalNode("pairStep", "P1"),
                LogicalNode("tripleStep", "P2"),
                LogicalNode("pairEven", "P3", deps=("pairStep",)),
                LogicalNode("sixDividesThreeConsecutive", "Root", deps=("tripleStep", "pairEven"), is_root=True),
            ),
        )

        proof_impact = compute_cascade_impact(dag, changed_node_id="pairStep", change_kind="proof_only")
        self.assertEqual(
            proof_impact.invalidated_closure_nodes,
            ("pairStep", "pairEven", "sixDividesThreeConsecutive"),
        )
        self.assertEqual(proof_impact.reusable_unchanged_nodes, ("tripleStep",))
        self.assertEqual(proof_impact.pm_leaf_reverify_nodes, ("pairStep",))
        self.assertEqual(proof_impact.dispatch_freeze_batches, ())

        stmt_impact = compute_cascade_impact(dag, changed_node_id="pairStep", change_kind="statement_changed")
        self.assertEqual(
            stmt_impact.invalidated_closure_nodes,
            ("pairStep", "pairEven", "sixDividesThreeConsecutive"),
        )
        self.assertEqual(stmt_impact.reusable_unchanged_nodes, ("tripleStep",))
        self.assertEqual(stmt_impact.lca_replan_target, "sixDividesThreeConsecutive")
        self.assertEqual(stmt_impact.lca_keep_children, ("tripleStep",))
        self.assertEqual(len(stmt_impact.dispatch_freeze_batches), 1)

    def test_stub_revision_invalidates_only_drafts_using_the_previous_interface(self) -> None:
        for change in ({"frozen_type": "Q"}, {"declaration_name": "Other"}, {"dep_version": 2}):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as td:
                with closing(DraftStubStore(Path(td))) as store:
                    stub = dict(stub_id="step", owner_tag="a", declaration_name="Step", frozen_type="P")
                    store.register_stub(**stub)
                    store.register_stub(
                        stub_id="step_extra", owner_tag="b", declaration_name="Extra", frozen_type="R"
                    )
                    for name, deps in (("old", ["step", "step_extra"]), ("other", ["step_extra"])):
                        store.record_speculative_draft(
                            draft_id=name, logical_id=name, upstream_stub_ids=deps, proof_body="draft"
                        )

                    store.register_stub(**(stub | change))
                    store.record_speculative_draft(
                        draft_id="new", logical_id="new", upstream_stub_ids=["step"], proof_body="updated"
                    )
                    independent = store.discharge_stub_and_find_promotable("step_extra")
                    self.assertEqual([r["draft_id"] for r in independent], ["other"])
                    ready = store.discharge_stub_and_find_promotable("step")
                    ready_ids = {r["draft_id"] for r in ready}
                    self.assertIn("new", ready_ids)
                    self.assertNotIn("old", ready_ids)

    def test_stub_renewal_preserves_drafts_for_an_unchanged_interface(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            with closing(DraftStubStore(Path(td))) as store:
                stub = dict(stub_id="step", owner_tag="a", declaration_name="Step")
                store.register_stub(**stub, frozen_type="P")
                store.record_speculative_draft(
                    draft_id="d", logical_id="leaf", upstream_stub_ids=["step"], proof_body="draft"
                )
                store.register_stub(**stub, frozen_type=" P ", ttl_secs=120)
                ready = store.discharge_stub_and_find_promotable("step")
                self.assertEqual([r["draft_id"] for r in ready], ["d"])

    def test_formal_vs_draft_sqlite_physical_isolation_and_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state = Path(td)
            formal = FormalLedgerStore(state)
            draft = DraftStubStore(state)
            self.assertNotEqual(formal.db_path, draft.db_path)

            # 150 verification refs stored without PM's 32/128 truncation
            for idx in range(150):
                formal.record_verification_ref(
                    task_key="bsd-v1",
                    logical_id="subgoal-1",
                    request_id=f"vj_{idx:032x}",
                    outcome="passed",
                    receipt_sha256=f"{idx:064x}",
                )
            self.assertEqual(len(formal.list_verification_refs("bsd-v1", "subgoal-1")), 150)

            # Contribution deduplication on retry/replay
            first = formal.record_contribution(
                root_version="bsd-root-v1",
                logical_id="pairStep",
                accepted_content_sha256="a" * 64,
                member_tag="member-alpha",
                receipt_sha256="b" * 64,
            )
            duplicate = formal.record_contribution(
                root_version="bsd-root-v1",
                logical_id="pairStep",
                accepted_content_sha256="a" * 64,
                member_tag="member-alpha",
                receipt_sha256="c" * 64,
            )
            self.assertTrue(first)
            self.assertFalse(duplicate)

            # Draft sorry-stub lifecycle: cascade invalidation vs. discharge promotion
            draft.register_stub(stub_id="stub_A", owner_tag="m1", declaration_name="BSD.lemmaA", frozen_type="Nat")
            draft.register_stub(stub_id="stub_B", owner_tag="m2", declaration_name="BSD.lemmaB", frozen_type="Nat")
            draft.record_speculative_draft(
                draft_id="d1",
                logical_id="downstream_1",
                upstream_stub_ids=["stub_A", "stub_B"],
                proof_body="by sorry",
            )
            self.assertEqual(draft.discharge_stub_and_find_promotable("stub_A"), [])
            promotable = draft.discharge_stub_and_find_promotable("stub_B")
            self.assertEqual(len(promotable), 1)
            self.assertEqual(promotable[0]["logical_id"], "downstream_1")

            # Verify signed_receipt cannot be injected into draft DB
            with self.assertRaises(sqlite3.IntegrityError):
                draft._conn.execute(
                    """
                    INSERT INTO speculative_drafts
                        (draft_id, logical_id, upstream_stubs, proof_body, source_sha256,
                         capability, signed_receipt, draft_status, updated_at_ms)
                    VALUES ('bad', 'x', '[]', 'p', 's', 'lean4:l1-draft', 'FORGED_MAC', 'draft_passed', 1)
                    """
                )

            staled = draft.invalidate_dependents_of_stub("stub_A")
            self.assertEqual(staled, ["downstream_1"])
            formal.close()
            draft.close()


if __name__ == "__main__":
    unittest.main()
