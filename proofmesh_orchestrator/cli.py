"""Command-line entrypoint (`pm-orch`) for ProofMesh-Orchestrator."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import signal
import sys
from typing import Sequence

from .ceremony import CeremonySpec, build_ceremony_plan
from .cutover import WindowEvidence, audit_shadow_window
from .graph import LogicalDag, LogicalNode, compile_dag


def _demo_consecutive_dag() -> LogicalDag:
    return LogicalDag(
        module_name="Pilot.Consecutive",
        nodes=(
            LogicalNode("pairStep", "∀ n : Nat, (n + 1) * (n + 2) = n * (n + 1) + 2 * (n + 1)"),
            LogicalNode("tripleStep", "∀ n : Nat, (n + 1) * (n + 2) * (n + 3) = n * (n + 1) * (n + 2) + 3 * ((n + 1) * (n + 2))"),
            LogicalNode("pairEven", "∀ n : Nat, 2 ∣ n * (n + 1)", deps=("pairStep",)),
            LogicalNode(
                "sixDividesThreeConsecutive",
                "∀ n : Nat, 6 ∣ n * (n + 1) * (n + 2)",
                deps=("tripleStep", "pairEven"),
                is_root=True,
            ),
        ),
    )


def _demo_high_fanin_dag(fanin: int) -> LogicalDag:
    leaves = [
        LogicalNode(f"lemma_{i:04d}", f"1 + {i} = {i} + 1")
        for i in range(fanin)
    ]
    root = LogicalNode(
        "bsd_subgoal_root",
        "True",
        deps=tuple(n.node_id for n in leaves),
        is_root=True,
    )
    return LogicalDag(module_name="BSD.DemoFanin", nodes=tuple(leaves) + (root,))


def _unique(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("duplicate field")
    return result


def _read_evidence(path: Path) -> WindowEvidence:
    if not path.is_file() or path.is_symlink():
        raise ValueError("expected local evidence file")
    with path.open("rb") as stream:
        data = stream.read(32 * 1024 * 1024 + 1)
    if len(data) > 32 * 1024 * 1024 or b"\x00" in data:
        raise ValueError("bad evidence boundary")
    document = json.loads(data.decode("utf-8", "strict"), object_pairs_hook=_unique)
    if not isinstance(document, dict) or type(document.get("ingress")) is not list:
        raise ValueError("missing external ingress")
    index = {}
    for record in document["ingress"]:
        if type(record) is not dict or set(record) != {"lane", "id_hash", "request_sha256", "sends"}:
            raise ValueError("invalid external ingress")
        key = (record["lane"], record["id_hash"])
        if key in index:
            raise ValueError("duplicate external ingress")
        index[key] = (record["request_sha256"], record["sends"])
    return WindowEvidence(**(document | {"ingress": index}))


def main(argv: Sequence[str] | None = None) -> int:
    if hasattr(signal, "SIGPIPE"):
        signal.signal(signal.SIGPIPE, signal.SIG_DFL)
    parser = argparse.ArgumentParser(prog="pm-orch", description="ProofMesh companion orchestrator CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_compile = sub.add_parser("compile-dag", help="Compile a logical DAG into PM <=8-child / <=32-dep plan")
    p_compile.add_argument("--input", type=Path, help="Input logical DAG JSON file")
    p_compile.add_argument("--demo-fanin", type=int, default=70, help="Generate synthetic high-fanin DAG")
    p_compile.add_argument("--out", type=Path, help="Write compiled plan JSON to path")

    p_chain = sub.add_parser("lower-chain", help="Lower an N-layer serial chain into parallel implication leaves")
    p_chain.add_argument("--layers", type=int, default=378, help="Chain depth (default: 378)")

    p_casc = sub.add_parser("analyze-cascade", help="Compute invalidation closure, freeze batches, and LCA rebase")
    p_casc.add_argument("--demo-consecutive", action="store_true", default=True)
    p_casc.add_argument("--changed", required=True, help="Logical node ID that changed")
    p_casc.add_argument("--change-kind", choices=("proof_only", "statement_changed"), default="proof_only")

    p_shadow = sub.add_parser("audit-shadow", help="Check an M7 journal and its independent window evidence")
    p_shadow.add_argument("--shadow-db", type=Path, required=True)
    p_shadow.add_argument("--window-hours", type=float, default=72.0)
    p_shadow.add_argument("--min-compared", type=int, default=3000)
    p_shadow.add_argument("--pending-notices", type=int)
    p_shadow.add_argument("--evidence", type=Path, help="reviewed counts and hashed ingress for the same closed window")

    p_cer = sub.add_parser("plan-ceremony", help="Validate disjoint multi-party TrustRoot ceremony spec")
    p_cer.add_argument("--spec", type=Path, required=True)

    args = parser.parse_args(argv)

    if args.cmd == "compile-dag":
        if args.input:
            raw = json.loads(args.input.read_text(encoding="utf-8"))
            nodes = tuple(
                LogicalNode(
                    node_id=n["node_id"],
                    proposition=n["proposition"],
                    deps=tuple(n.get("deps", ())),
                    is_root=bool(n.get("is_root", False)),
                )
                for n in raw["nodes"]
            )
            dag = LogicalDag(
                module_name=raw["module_name"],
                nodes=nodes,
                allowed_imports=tuple(raw.get("allowed_imports", ())),
            )
        else:
            dag = _demo_high_fanin_dag(args.demo_fanin)
        plan = compile_dag(dag)
        text = json.dumps(plan.to_dict(), ensure_ascii=False, indent=2)
        if args.out:
            args.out.write_text(text + "\n", encoding="utf-8")
        else:
            print(text)
        return 0

    if args.cmd == "lower-chain":
        from .cascade import lower_chain_to_parallel_implications

        layers = [(f"H{i}", f"Prop_{i}") for i in range(args.layers + 1)]
        lowered = lower_chain_to_parallel_implications(module_name="BSD.DeepChain", chain_layers=layers)
        summary = {
            "original_depth": lowered.original_depth,
            "parallel_leaf_count": lowered.parallel_leaf_count,
            "glue_tree_depth": lowered.glue_tree_depth,
            "replan_steps": len(lowered.compiled_plan.replan_steps),
        }
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    if args.cmd == "analyze-cascade":
        from .cascade import compute_cascade_impact

        dag = _demo_consecutive_dag()
        impact = compute_cascade_impact(dag, changed_node_id=args.changed, change_kind=args.change_kind)
        print(json.dumps(impact.to_dict(), ensure_ascii=False, indent=2))
        return 0

    if args.cmd == "audit-shadow":
        try:
            proof = _read_evidence(args.evidence) if args.evidence else None
        except (ValueError, TypeError, OSError, OverflowError, RecursionError):
            print(json.dumps({"gate_passed": False, "reasons": ["invalid_external_evidence"]}))
            return 1
        report = audit_shadow_window(
            args.shadow_db,
            evidence=proof,
            now_ms=proof.end_ms if proof is not None else None,
            window_hours=args.window_hours,
            min_compared=args.min_compared,
            pending_quarantine_notices=args.pending_notices,
        )
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0 if report.gate_passed else 1

    if args.cmd == "plan-ceremony":
        raw = json.loads(args.spec.read_text(encoding="utf-8"))
        spec = CeremonySpec(
            update_root_pubkeys=tuple(raw["update_root_pubkeys"]),
            update_root_threshold=int(raw["update_root_threshold"]),
            update_release_pubkeys=tuple(raw["update_release_pubkeys"]),
            update_release_threshold=int(raw["update_release_threshold"]),
            pack_base_pubkeys=tuple(raw["pack_base_pubkeys"]),
            pack_base_threshold=int(raw["pack_base_threshold"]),
            pack_extension_pubkeys=tuple(raw.get("pack_extension_pubkeys", ())),
            pack_extension_threshold=raw.get("pack_extension_threshold"),
        )
        plan = build_ceremony_plan(spec)
        print(json.dumps(plan.to_dict(), ensure_ascii=False, indent=2))
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
