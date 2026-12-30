"""Read-only M7 `shadow.db` 72-hour window auditor and D12 zero-404 queue-drain gate."""

from __future__ import annotations

from collections import Counter
from contextlib import closing
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
import re
import sqlite3
import time
from typing import Any

from ..store import open_readonly_sqlite


@dataclass(frozen=True)
class ShadowAuditReport:
    gate_passed: bool
    reasons: tuple[str, ...]
    window_hours: float
    min_compared_required: int
    total_jobs_in_window: int
    compared_jobs: int
    matched_verdicts: int
    expected_differences: int
    divergences: int
    soundness_critical_divergences: int
    plan_unavailable_inconclusive: int
    other_inconclusive: int
    inflight_unsettled: int
    lost_observations: int
    pending_quarantine_notices: int
    per_lane_compared: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DrainReadiness:
    ready_to_switch: bool
    reasons: tuple[str, ...]
    outgoing_queued_jobs: int
    outgoing_leased_jobs: int
    outgoing_busy_slots: int
    shadow_inflight_jobs: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class WindowEvidence:
    """Separate client and operator records. Never include these fields in public reports."""

    start_ms: int
    end_ms: int
    uninterrupted: bool
    # (lane, SHA-256 of request ID) -> (relay Request fingerprint, number of sends)
    ingress: dict[tuple[str, str], tuple[str, int]]
    protocol_errors: int
    candidate_notifications: int
    verified_receipt_pairs: int
    old_history_reverified: bool
    rollback_ms: int


def _number(n) -> bool:
    return type(n) is int and 0 <= n < 2**63


def _hex(value) -> bool:
    return type(value) is str and re.fullmatch("[a-f0-9]{64}", value) is not None and value != "0" * 64


def _lane(value) -> str:
    if type(value) is str and re.fullmatch("[A-Z0-9_]{1,32}", value):
        return value
    raise ValueError("invalid lane")


def _key(row):
    name = row["request_id"]
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9:_.-]{1,128}", name):
        raise ValueError("invalid identifier")
    return _lane(row["lane"]), sha256(name.encode("ascii")).hexdigest()


def _lost(conn) -> int:
    rows = conn.execute("SELECT id,count FROM lost LIMIT 2").fetchall()
    if len(rows) != 1 or not _number(rows[0]["id"]) or rows[0]["id"] != 1 or not _number(rows[0]["count"]):
        raise ValueError("missing or invalid loss counter")
    return rows[0]["count"]


def _tables(conn):
    names = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name IN ('jobs','submissions','lost')"
    )}
    required = {
        "jobs": {"lane", "request_id", "request_sha256", "capability", "followed", "class",
                 "kind", "primary_verdict", "candidate_verdict", "at_ms"},
        "submissions": {"lane", "request_id", "endpoint", "primary_status", "primary_code",
                        "candidate_status", "candidate_code", "class", "kind", "at_ms"},
        "lost": {"id", "count"},
    }
    if names != required.keys() or any(
        not columns <= {r["name"] for r in conn.execute(f"PRAGMA table_info({name})")}
        for name, columns in required.items()
    ):
        raise ValueError("not a complete shadow journal")


def _snapshot(path: Path, cutoff_ms: int, now_ms: int):
    # Read one coherent, short-lived snapshot. Release the external WAL before processing.
    with closing(open_readonly_sqlite(path)) as conn:
        deadline = time.monotonic() + 3
        conn.set_progress_handler(lambda: time.monotonic() > deadline, 10000)
        conn.execute("BEGIN")
        _tables(conn)
        lost = _lost(conn)
        for table in ("jobs", "submissions"):
            if conn.execute(
                f"SELECT 1 FROM {table} WHERE typeof(at_ms)!='integer' OR at_ms<0 OR at_ms>? LIMIT 1",
                (now_ms,),
            ).fetchone():
                raise ValueError("invalid event time")
        jobs = conn.execute(
            "SELECT lane,request_id,request_sha256,capability,followed,class,kind,"
            "primary_verdict,candidate_verdict FROM jobs WHERE at_ms BETWEEN ? AND ? LIMIT 100001",
            (cutoff_ms, now_ms),
        ).fetchall()
        submissions = conn.execute(
            "SELECT lane,request_id,class,kind,endpoint,primary_status,primary_code,"
            "candidate_status,candidate_code FROM submissions WHERE at_ms BETWEEN ? AND ? LIMIT 500001",
            (cutoff_ms, now_ms),
        ).fetchall()
        if len(jobs) > 100000 or len(submissions) > 500000:
            raise ValueError("snapshot exceeds bounded audit size")
    return lost, jobs, submissions


def _acknowledged(row):
    codes = (row["primary_code"], row["candidate_code"])
    return (row["endpoint"] in ("/v1/enqueue", "/v1/enqueue-lean")
            and all(_number(row[key]) and 200 <= row[key] <= 202
                    for key in ("primary_status", "candidate_status"))
            and all(code in ("enqueued", "replayed") for code in codes)
            and (row["class"], row["kind"]) == (
                ("match", "acknowledged") if codes[0] == codes[1] else ("expected", "enqueued_or_replayed")
            ))


def _evidence_ok(evidence, start, end, observed):
    if not isinstance(evidence, WindowEvidence) or not observed:
        return False
    if not (evidence.uninterrupted is True and evidence.old_history_reverified is True
            and _number(evidence.start_ms) and _number(evidence.end_ms)
            and evidence.start_ms == start and evidence.end_ms == end
            and _number(evidence.rollback_ms) and evidence.rollback_ms > 0
            and _number(evidence.protocol_errors) and evidence.protocol_errors == 0
            and _number(evidence.candidate_notifications) and evidence.candidate_notifications == 0
            and _number(evidence.verified_receipt_pairs) and evidence.verified_receipt_pairs == len(observed)
            and type(evidence.ingress) is dict and evidence.ingress == observed):
        return False
    return all(_number(count) and count > 0 for _, count in evidence.ingress.values())


def audit_shadow_window(
    shadow_db_path: Path, *, window_hours: float = 72.0, min_compared: int = 3000,
    max_other_inconclusive_ratio: float = 0.0, pending_quarantine_notices: int | None = None,
    require_quarantine_outbox_clean: bool = True, now_ms: int | None = None,
    evidence: WindowEvidence | None = None,
) -> ShadowAuditReport:
    """Check formal traffic only. A clean report is never a production authorization."""
    reasons = []
    if now_ms is None:
        now_ms = time.time_ns() // 1_000_000
    if (not _number(now_ms) or type(window_hours) not in (int, float)
            or not 72 <= window_hours <= 1_000_000 or not _number(min_compared) or min_compared < 3000):
        reasons.append("invalid_or_weakened_window")
        window_hours, min_compared = 72, 3000
        if not _number(now_ms):
            now_ms = 0
    if now_ms > time.time_ns() // 1_000_000:
        reasons.append("future_window")
    cutoff = now_ms - int(window_hours * 3_600_000)
    if cutoff < 0:
        reasons.append("invalid_window_start")
    if require_quarantine_outbox_clean is not True or max_other_inconclusive_ratio != 0:
        reasons.append("relaxed_safety_check")
    if not _number(pending_quarantine_notices):
        reasons.append("missing_quarantine_count")
        pending_quarantine_notices = -1
    elif pending_quarantine_notices:
        reasons.append(f"pending_quarantine_notices={pending_quarantine_notices}_would_demote_members")

    lost = -1
    jobs = []
    per_lane = Counter()
    observed = {}
    matched = expected = divergences = critical = plans = other = inflight = 0
    formal = {"lean4:l1", "lean4:l1-glue", "lean4:axioms", "lean4:module-build",
              "lean4:l2", "lean4:certificate"}
    try:
        lost, jobs, submissions = _snapshot(shadow_db_path, cutoff, now_ms)
        sent = Counter()
        plan_missing = set()
        gaps = 0
        for row in submissions:
            key = _key(row)
            sent[key] += 1
            if row["kind"] == "plan_unavailable":
                plan_missing.add(key)
            gaps += not _acknowledged(row)
        if gaps:
            reasons.append(f"submission_gaps={gaps}")
        for row in jobs:
            key = _key(row)
            fingerprint = row["request_sha256"]
            if key in observed or not _hex(fingerprint):
                raise ValueError("duplicate or malformed request")
            observed[key] = fingerprint, sent[key]
            cls, kind = row["class"], row["kind"]
            if cls is None:
                inflight += 1
            elif cls == "divergence":
                divergences += 1
                critical += kind in ("candidate_accepts", "candidate_lost_job")
            elif cls == "expected":
                expected += 1
            elif (cls == "match" and kind == "verdict" and _number(row["followed"]) and row["followed"] == 1
                  and row["capability"] in formal and row["primary_verdict"] in ("passed", "rejected")
                  and row["primary_verdict"] == row["candidate_verdict"]):
                matched += 1
                per_lane[key[0]] += 1
            elif cls == "inconclusive" and (kind == "plan_unavailable" or
                                             (kind == "not_mirrored" and key in plan_missing)):
                plans += 1
            else:
                other += 1
        if len({(lane, digest) for (lane, _), (digest, _) in observed.items()}) != len(observed):
            reasons.append("duplicate_request_binding")
        if not sent or sent.keys() != observed.keys():
            reasons.append("submission_job_set_mismatch")
    except (OSError, sqlite3.Error, ValueError, TypeError, OverflowError, AttributeError):
        reasons.append("missing_or_invalid_shadow_data")
    if lost != 0:
        reasons.append(f"shadow_observations_lost={lost}")
    if divergences:
        reasons.append(f"divergences={divergences}(soundness_critical={critical})")
    if expected or plans or other or inflight:
        reasons.append("unresolved_or_uncompared_jobs")
    if matched < min_compared:
        reasons.append(f"insufficient_compared_jobs={matched}<{min_compared}")
    if not _evidence_ok(evidence, cutoff, now_ms, observed):
        reasons.append("missing_or_inconsistent_external_evidence")
    return ShadowAuditReport(
        gate_passed=not reasons, reasons=tuple(reasons), window_hours=window_hours,
        min_compared_required=min_compared, total_jobs_in_window=len(jobs), compared_jobs=matched,
        matched_verdicts=matched, expected_differences=expected, divergences=divergences,
        soundness_critical_divergences=critical, plan_unavailable_inconclusive=plans,
        other_inconclusive=other, inflight_unsettled=inflight, lost_observations=lost,
        pending_quarantine_notices=pending_quarantine_notices, per_lane_compared=dict(per_lane),
    )


def check_d12_drain_ready(
    outgoing_stats: dict[str, Any], *, shadow_db_path: Path | None = None,
) -> DrainReadiness:
    """A missing counter, unreadable journal or either side still pending prevents drain."""
    reasons = []
    counts = []
    for key in ("queued_jobs", "leased_jobs", "busy_slots"):
        n = outgoing_stats.get(key) if isinstance(outgoing_stats, dict) else None
        if not _number(n):
            reasons.append(f"missing_or_invalid_{key}")
            n = -1
        elif n:
            reasons.append(f"outgoing_{key}={n}")
        counts.append(n)
    pending = -1
    try:
        if shadow_db_path is None:
            raise ValueError("no shadow data")
        lost, jobs, submissions = _snapshot(shadow_db_path, 0, time.time_ns() // 1_000_000)
        if lost:
            reasons.append("shadow_observations_lost")
        # Draining is independent of M7 agreement. A known terminal fault still
        # closes work, but a missing or unrecognized verdict cannot prove that.
        terminal = {"passed", "rejected", "not_run", "fault:resource_limit", "fault:timeout", "fault:environment"}
        pending = sum(
            row["class"] not in ("match", "expected", "divergence")
            or not row["kind"] or row["primary_verdict"] not in terminal
            or row["candidate_verdict"] not in terminal
            or not _hex(row["request_sha256"])
            or not _number(row["followed"]) or row["followed"] != 1
            for row in jobs
        )
        if pending:
            reasons.append(f"shadow_inflight_jobs={pending}")
        if any(not _acknowledged(row) for row in submissions):
            reasons.append("unsettled_submissions")
        keys = {_key(row) for row in jobs}
        if not keys or len(keys) != len(jobs) or keys != {_key(row) for row in submissions}:
            reasons.append("submission_job_set_mismatch")
    except (OSError, sqlite3.Error, ValueError, TypeError, OverflowError, AttributeError):
        reasons.append("missing_or_invalid_shadow_data")
    return DrainReadiness(not reasons, tuple(reasons), *counts, pending)
