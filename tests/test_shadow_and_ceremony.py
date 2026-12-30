from __future__ import annotations

from contextlib import redirect_stdout
from dataclasses import asdict, replace
from hashlib import sha256
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from proofmesh_orchestrator.ceremony import CeremonySpec, build_ceremony_plan
from proofmesh_orchestrator.cli import main
from proofmesh_orchestrator.cutover import WindowEvidence, audit_shadow_window, check_d12_drain_ready


def _hex_key(byte_val: int) -> str:
    return f"{byte_val:02x}" * 32


END = 1_700_000_000_000
START = END - 72 * 3600 * 1000
EMPTY = dict(queued_jobs=0, leased_jobs=0, busy_slots=0)


def sh(s):
    return sha256(s.encode()).hexdigest()


class ShadowAndCeremonyTests(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.path = Path(td.name) / "shadow.db"
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE lost(id INTEGER PRIMARY KEY, count INTEGER);
            INSERT INTO lost VALUES(1,0);
            CREATE TABLE jobs(lane,request_id,request_sha256,capability,followed,class,kind,
                primary_verdict,candidate_verdict,at_ms);
            CREATE TABLE submissions(lane,request_id,class,kind,endpoint,primary_status,primary_code,
                candidate_status,candidate_code,at_ms);
        """)
        ingress = {}
        values = []
        for i in range(3000):
            name = f"j{i}"
            stamp = START + 86_400 * i
            fingerprint = sh("req" + name)
            ingress["L1", sh(name)] = (fingerprint, 1)
            values.append((name, fingerprint, stamp))
        self.db.executemany(
            "INSERT INTO jobs VALUES('L1',?,?,'lean4:l1',1,'match','verdict','passed','passed',?)", values
        )
        self.db.executemany(
            "INSERT INTO submissions VALUES('L1',?,'match','acknowledged','/v1/enqueue-lean',"
            "200,'enqueued',200,'enqueued',?)", [(name, t) for name, _, t in values],
        )
        self.db.commit()
        self.evidence = WindowEvidence(START, END, True, ingress, 0, 0, 3000, True, 30)

    def audit(self, **opts):
        return audit_shadow_window(self.path, **(dict(now_ms=END, evidence=self.evidence,
                                                      pending_quarantine_notices=0) | opts))

    def mutate(self, statement):
        self.db.execute(statement)
        self.db.commit()

    def test_shadow_72h_window_and_quarantine_notice_gate(self):
        self.assertTrue(check_d12_drain_ready(EMPTY, shadow_db_path=self.path).ready_to_switch)
        self.mutate("INSERT INTO jobs VALUES('L1','history','old','lean4:l1',1,'divergence',"
                    f"'candidate_accepts','rejected','passed',{START-1})")
        result = self.audit()
        self.assertTrue(result.gate_passed, result.reasons)
        self.assertEqual(result.compared_jobs, 3000)
        self.assertIn("pending_quarantine_notices=3_would_demote_members",
                      self.audit(pending_quarantine_notices=3).reasons)
        self.assertFalse(self.audit(window_hours=71).gate_passed)
        self.assertFalse(self.audit(min_compared=2999).gate_passed)
        self.assertFalse(self.audit(evidence=None).gate_passed)
        self.assertFalse(self.audit(pending_quarantine_notices=None).gate_passed)
        self.assertFalse(self.audit(pending_quarantine_notices=2).gate_passed)

    def test_cli_external_evidence(self):
        evidence = asdict(self.evidence)
        evidence["ingress"] = [dict(lane=lane, id_hash=name, request_sha256=fp, sends=n)
                               for (lane, name), (fp, n) in self.evidence.ingress.items()]
        path = self.path.parent / "external.json"
        path.write_text(json.dumps(evidence), encoding="utf-8")
        cmd = ["audit-shadow", "--shadow-db", str(self.path), "--pending-notices", "0"]
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(main(cmd), 1)
            self.assertEqual(main(cmd + ["--evidence", str(path)]), 0)
            evidence["ingress"].append(evidence["ingress"][0])
            path.write_text(json.dumps(evidence), encoding="utf-8")
            self.assertEqual(main(cmd + ["--evidence", str(path)]), 1)
        self.assertNotIn(sh("j0"), output.getvalue())

    def test_no_equivalent_counts_with_wrong_ids(self):
        self.evidence.ingress["L1", sh("new")] = self.evidence.ingress.pop(("L1", sh("j1")))
        self.assertFalse(self.audit().gate_passed)

    def test_external_prerequisites(self):
        for delta in (dict(uninterrupted=False), dict(protocol_errors=1), dict(candidate_notifications=1),
                      dict(verified_receipt_pairs=2999), dict(old_history_reverified=False),
                      dict(rollback_ms=0), dict(start_ms=START+1), dict(end_ms=END+1)):
            with self.subTest(field=list(delta)):
                self.assertFalse(self.audit(evidence=replace(self.evidence, **delta)).gate_passed)

    def test_missing_loss_counter_and_future(self):
        self.mutate(f"UPDATE jobs SET at_ms={END+1} WHERE request_id='j0'")
        self.assertFalse(self.audit().gate_passed)
        self.mutate(f"UPDATE jobs SET at_ms={START} WHERE request_id='j0'")
        self.mutate("DELETE FROM lost")
        self.assertFalse(self.audit().gate_passed)
        self.assertFalse(check_d12_drain_ready(EMPTY, shadow_db_path=self.path).ready_to_switch)
        self.mutate("DROP TABLE lost")
        self.assertFalse(self.audit().gate_passed)

    def test_hazards_are_never_valid_comparisons(self):
        for change in ("class=NULL, candidate_verdict=NULL", "class='expected'", "class='unexpected'",
                       "kind='timeout'", "followed=0", "capability='lean4:l1-draft'",
                       "primary_verdict='timeout',candidate_verdict='timeout'",
                       "class='divergence',kind='candidate_accepts',primary_verdict='rejected'"):
            with self.subTest(change=change):
                self.mutate(f"UPDATE jobs SET {change} WHERE request_id='j0'")
                result = self.audit()
                self.assertFalse(result.gate_passed)
                self.assertEqual(result.compared_jobs, 2999)
                self.mutate("UPDATE jobs SET class='match',kind='verdict',followed=1,"
                            "capability='lean4:l1',primary_verdict='passed',candidate_verdict='passed' "
                            "WHERE request_id='j0'")
        self.assertEqual(result.soundness_critical_divergences, 1)
        self.mutate("UPDATE lost SET count=1")
        self.assertFalse(self.audit().gate_passed)

    def test_plan_unavailable_only_correlates_exact_id(self):
        self.mutate("UPDATE jobs SET class='inconclusive',kind='not_mirrored',candidate_verdict=NULL "
                    "WHERE request_id IN ('j1','j2')")
        self.mutate("UPDATE submissions SET class='inconclusive',kind='plan_unavailable' "
                    "WHERE request_id IN ('j2','j3')")
        report = self.audit()
        self.assertEqual(report.plan_unavailable_inconclusive, 1)
        self.assertEqual(report.other_inconclusive, 1)
        self.assertFalse(report.gate_passed)

    def test_d12_drain_readiness(self):
        for stats in ({}, EMPTY | {"busy_slots": None}, EMPTY | {"leased_jobs": False},
                      EMPTY | {"queued_jobs": -1}, EMPTY | {"queued_jobs": "0"}):
            self.assertFalse(check_d12_drain_ready(stats, shadow_db_path=self.path).ready_to_switch)
        self.assertFalse(check_d12_drain_ready(EMPTY).ready_to_switch)
        self.assertFalse(check_d12_drain_ready(EMPTY | {"busy_slots": 1}, shadow_db_path=self.path).ready_to_switch)
        self.assertFalse(check_d12_drain_ready(EMPTY | {"leased_jobs": 1}, shadow_db_path=self.path).ready_to_switch)
        self.mutate("UPDATE jobs SET candidate_verdict='unknown' WHERE request_id='j2'")
        self.assertFalse(check_d12_drain_ready(EMPTY, shadow_db_path=self.path).ready_to_switch)
        self.mutate("UPDATE jobs SET class=NULL,candidate_verdict=NULL WHERE request_id='j2'")
        report = check_d12_drain_ready(EMPTY, shadow_db_path=self.path)
        self.assertFalse(report.ready_to_switch)
        self.assertEqual(report.shadow_inflight_jobs, 1)

    def test_unlinked_jobs_and_empty_journals_do_not_establish_drain(self):
        self.mutate("DELETE FROM submissions")
        self.assertFalse(check_d12_drain_ready(EMPTY, shadow_db_path=self.path).ready_to_switch)
        self.assertFalse(self.audit().gate_passed)
        self.mutate("DELETE FROM jobs")
        self.assertFalse(check_d12_drain_ready(EMPTY, shadow_db_path=self.path).ready_to_switch)

    def test_missing_timestamp_cannot_inherit_the_requested_window(self):
        self.mutate("ALTER TABLE jobs RENAME COLUMN at_ms TO unknown_clock")
        self.assertFalse(self.audit().gate_passed)
        self.assertFalse(check_d12_drain_ready(EMPTY, shadow_db_path=self.path).ready_to_switch)

    def test_retry_must_match_both_journal_and_external_count(self):
        self.mutate("INSERT INTO submissions SELECT * FROM submissions WHERE request_id='j2'")
        self.assertFalse(self.audit().gate_passed)
        self.evidence.ingress["L1", sh("j2")] = (sh("reqj2"), 2)
        self.assertTrue(self.audit().gate_passed)
        self.mutate("UPDATE submissions SET candidate_status=NULL WHERE request_id='j2'")
        self.assertFalse(self.audit().gate_passed)
        self.assertFalse(check_d12_drain_ready(EMPTY, shadow_db_path=self.path).ready_to_switch)


class CeremonyTests(unittest.TestCase):
    def test_ceremony_enforces_strictly_disjoint_multiparty_keys(self) -> None:
        good = CeremonySpec(
            update_root_pubkeys=(_hex_key(1), _hex_key(2), _hex_key(3)),
            update_root_threshold=2,
            update_release_pubkeys=(_hex_key(4), _hex_key(5)),
            update_release_threshold=2,
            pack_base_pubkeys=(_hex_key(6), _hex_key(7), _hex_key(8)),
            pack_base_threshold=2,
            pack_extension_pubkeys=(_hex_key(9), _hex_key(10)),
            pack_extension_threshold=2,
        )
        plan = build_ceremony_plan(good)
        self.assertIn("update-root.draft", plan.update_root_draft_cmd)
        self.assertIn("pack-root.draft", plan.pack_root_draft_cmd)

        overlapping = CeremonySpec(
            update_root_pubkeys=(_hex_key(1), _hex_key(2)),
            update_root_threshold=2,
            update_release_pubkeys=(_hex_key(3), _hex_key(4)),
            update_release_threshold=2,
            pack_base_pubkeys=(_hex_key(1), _hex_key(5)),  # Reuses key 1 across update & pack!
            pack_base_threshold=2,
        )
        with self.assertRaisesRegex(ValueError, "strictly disjoint"):
            build_ceremony_plan(overlapping)


if __name__ == "__main__":
    unittest.main()
