"""Physically isolated SQLite WAL ledgers for formal orchestration vs. draft sorry stubs."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3
import time

FORMAL_APP_ID = 0x504D_4F46  # "PMOF"
DRAFT_APP_ID = 0x504D_4F44   # "PMOD"


def _now_ms() -> int:
    return int(time.time() * 1000)


def _open_wal_rw(path: Path, app_id: int) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA foreign_keys = ON;")
    existing_app = conn.execute("PRAGMA application_id;").fetchone()[0]
    if existing_app not in (0, app_id):
        conn.close()
        raise RuntimeError(f"refusing to open foreign database {path} (app_id={existing_app:#x})")
    if existing_app == 0:
        conn.execute(f"PRAGMA application_id = {app_id};")
    return conn


def open_readonly_sqlite(path: Path) -> sqlite3.Connection:
    """Open an external SQLite database (e.g., shadow.db or pmev.sqlite3) strictly read-only."""
    if not path.is_file():
        raise FileNotFoundError(f"SQLite file not found: {path}")
    uri = path.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=2.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    conn.execute("PRAGMA trusted_schema=OFF")
    return conn


class FormalLedgerStore:
    """Lossless full-graph index, verification job ledger, and deduplicated contribution store.

    Physically separated from `DraftStubStore` so `sorry` draft states can never leak into
    formal dependency indexes or contribution counts.
    """

    def __init__(self, state_dir: Path) -> None:
        self.db_path = state_dir / "formal_ledger.sqlite3"
        self._conn = _open_wal_rw(self.db_path, FORMAL_APP_ID)
        self._migrate()

    def close(self) -> None:
        self._conn.close()

    def _migrate(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS compiled_nodes (
                task_key           TEXT NOT NULL,
                logical_id         TEXT NOT NULL,
                pm_node_id         TEXT,
                kind               TEXT NOT NULL
                                   CHECK (kind IN ('root', 'domain_hub', 'fanin_agg', 'leaf', 'implication_step')),
                statement          TEXT NOT NULL,
                statement_sha256   TEXT NOT NULL,
                parent_logical_id  TEXT,
                sync_state         TEXT NOT NULL DEFAULT 'planned'
                                   CHECK (sync_state IN ('planned', 'synced', 'verified', 'stale')),
                updated_at_ms      INTEGER NOT NULL,
                PRIMARY KEY (task_key, logical_id)
            ) STRICT;

            CREATE TABLE IF NOT EXISTS logical_edges (
                task_key           TEXT NOT NULL,
                dep_logical_id     TEXT NOT NULL,
                consumer_logical_id TEXT NOT NULL,
                PRIMARY KEY (task_key, dep_logical_id, consumer_logical_id)
            ) STRICT;

            -- Full lossless verification reference index (bypasses PM 32/row & 128/task soft caps).
            CREATE TABLE IF NOT EXISTS verification_refs (
                task_key           TEXT NOT NULL,
                logical_id         TEXT NOT NULL,
                pm_node_id         TEXT,
                request_id         TEXT NOT NULL,
                outcome            TEXT NOT NULL CHECK (outcome IN ('passed', 'failed', 'infra_fault')),
                receipt_sha256     TEXT NOT NULL,
                recorded_at_ms     INTEGER NOT NULL,
                PRIMARY KEY (task_key, request_id)
            ) STRICT;

            -- Deduplicated math contributions per handoff-040 §17:
            -- unique by (root_version, logical_id, accepted_content_sha256).
            CREATE TABLE IF NOT EXISTS math_contributions (
                root_version            TEXT NOT NULL,
                logical_id              TEXT NOT NULL,
                accepted_content_sha256 TEXT NOT NULL,
                member_tag              TEXT NOT NULL,
                receipt_sha256          TEXT NOT NULL,
                recorded_at_ms          INTEGER NOT NULL,
                PRIMARY KEY (root_version, logical_id, accepted_content_sha256)
            ) STRICT;
            """
        )

    def upsert_compiled_node(
        self,
        *,
        task_key: str,
        logical_id: str,
        kind: str,
        statement: str,
        parent_logical_id: str | None = None,
        pm_node_id: str | None = None,
        sync_state: str = "planned",
    ) -> None:
        digest = hashlib.sha256(statement.encode("utf-8")).hexdigest()
        now = _now_ms()
        self._conn.execute(
            """
            INSERT INTO compiled_nodes
                (task_key, logical_id, pm_node_id, kind, statement, statement_sha256,
                 parent_logical_id, sync_state, updated_at_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(task_key, logical_id) DO UPDATE SET
                pm_node_id = COALESCE(excluded.pm_node_id, compiled_nodes.pm_node_id),
                kind = excluded.kind,
                statement = excluded.statement,
                statement_sha256 = excluded.statement_sha256,
                parent_logical_id = excluded.parent_logical_id,
                sync_state = excluded.sync_state,
                updated_at_ms = excluded.updated_at_ms
            """,
            (task_key, logical_id, pm_node_id, kind, statement, digest, parent_logical_id, sync_state, now),
        )

    def record_edges(self, task_key: str, edges: list[tuple[str, str]]) -> None:
        self._conn.executemany(
            "INSERT OR IGNORE INTO logical_edges (task_key, dep_logical_id, consumer_logical_id) VALUES (?, ?, ?)",
            [(task_key, dep, consumer) for dep, consumer in edges],
        )

    def record_verification_ref(
        self,
        *,
        task_key: str,
        logical_id: str,
        request_id: str,
        outcome: str,
        receipt_sha256: str,
        pm_node_id: str | None = None,
    ) -> None:
        self._conn.execute(
            """
            INSERT OR REPLACE INTO verification_refs
                (task_key, logical_id, pm_node_id, request_id, outcome, receipt_sha256, recorded_at_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (task_key, logical_id, pm_node_id, request_id, outcome, receipt_sha256, _now_ms()),
        )

    def list_verification_refs(self, task_key: str, logical_id: str | None = None) -> list[dict]:
        if logical_id is None:
            rows = self._conn.execute(
                "SELECT * FROM verification_refs WHERE task_key = ? ORDER BY recorded_at_ms ASC",
                (task_key,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM verification_refs WHERE task_key = ? AND logical_id = ? ORDER BY recorded_at_ms ASC",
                (task_key, logical_id),
            ).fetchall()
        return [dict(r) for r in rows]

    def record_contribution(
        self,
        *,
        root_version: str,
        logical_id: str,
        accepted_content_sha256: str,
        member_tag: str,
        receipt_sha256: str,
    ) -> bool:
        """Record a verified merge contribution; returns False on duplicate retry/replay."""
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO math_contributions
                (root_version, logical_id, accepted_content_sha256, member_tag, receipt_sha256, recorded_at_ms)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (root_version, logical_id, accepted_content_sha256, member_tag, receipt_sha256, _now_ms()),
        )
        return cur.rowcount > 0


class DraftStubStore:
    """Physically isolated database for `sorry` interface stubs and speculative draft proofs."""

    def __init__(self, state_dir: Path) -> None:
        self.db_path = state_dir / "draft_stubs.sqlite3"
        self._conn = _open_wal_rw(self.db_path, DRAFT_APP_ID)
        self._migrate()

    def close(self) -> None:
        self._conn.close()

    def _migrate(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS interface_stubs (
                stub_id          TEXT PRIMARY KEY,
                owner_tag        TEXT NOT NULL,
                declaration_name TEXT NOT NULL,
                frozen_type      TEXT NOT NULL,
                type_sha256      TEXT NOT NULL,
                dep_version      INTEGER NOT NULL CHECK (dep_version >= 1),
                expires_at_ms    INTEGER NOT NULL,
                status           TEXT NOT NULL DEFAULT 'open_sorry'
                                 CHECK (status IN ('open_sorry', 'discharged', 'invalidated')),
                updated_at_ms    INTEGER NOT NULL
            ) STRICT;

            CREATE TABLE IF NOT EXISTS speculative_drafts (
                draft_id         TEXT PRIMARY KEY,
                logical_id       TEXT NOT NULL,
                upstream_stubs   TEXT NOT NULL,  -- sorted JSON array of stub_ids
                proof_body       TEXT NOT NULL,
                source_sha256    TEXT NOT NULL,
                capability       TEXT NOT NULL DEFAULT 'lean4:l1-draft'
                                 CHECK (capability = 'lean4:l1-draft'),
                signed_receipt   TEXT CHECK (signed_receipt IS NULL),
                draft_status     TEXT NOT NULL DEFAULT 'pending'
                                 CHECK (draft_status IN ('pending', 'draft_passed', 'draft_failed', 'stale_upstream', 'promoted')),
                updated_at_ms    INTEGER NOT NULL
            ) STRICT;

            -- The same stub ID can be reused for a revised interface. Invalidate old
            -- drafts in the same write as the revision, leaving lease renewals alone.
            CREATE TRIGGER IF NOT EXISTS invalidate_revised_stub_drafts
            AFTER UPDATE OF declaration_name, type_sha256, dep_version ON interface_stubs
            WHEN OLD.declaration_name != NEW.declaration_name
              OR OLD.type_sha256 != NEW.type_sha256
              OR OLD.dep_version != NEW.dep_version
            BEGIN
                UPDATE speculative_drafts
                SET draft_status = 'stale_upstream', updated_at_ms = NEW.updated_at_ms
                WHERE draft_status != 'stale_upstream'
                  AND NEW.stub_id IN (SELECT value FROM json_each(upstream_stubs));
            END;
            """
        )

    def register_stub(
        self,
        *,
        stub_id: str,
        owner_tag: str,
        declaration_name: str,
        frozen_type: str,
        dep_version: int = 1,
        ttl_secs: int = 86400,
    ) -> str:
        type_sha = hashlib.sha256(frozen_type.strip().encode("utf-8")).hexdigest()
        now = _now_ms()
        self._conn.execute(
            """
            INSERT INTO interface_stubs
                (stub_id, owner_tag, declaration_name, frozen_type, type_sha256,
                 dep_version, expires_at_ms, status, updated_at_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'open_sorry', ?)
            ON CONFLICT(stub_id) DO UPDATE SET
                owner_tag = excluded.owner_tag,
                declaration_name = excluded.declaration_name,
                frozen_type = excluded.frozen_type,
                type_sha256 = excluded.type_sha256,
                dep_version = excluded.dep_version,
                expires_at_ms = excluded.expires_at_ms,
                status = 'open_sorry',
                updated_at_ms = excluded.updated_at_ms
            """,
            (stub_id, owner_tag, declaration_name, frozen_type.strip(), type_sha, dep_version, now + ttl_secs * 1000, now),
        )
        return type_sha

    def record_speculative_draft(
        self,
        *,
        draft_id: str,
        logical_id: str,
        upstream_stub_ids: list[str],
        proof_body: str,
        draft_status: str = "draft_passed",
    ) -> None:
        source_sha = hashlib.sha256(proof_body.encode("utf-8")).hexdigest()
        stubs_json = json.dumps(sorted(set(upstream_stub_ids)))
        self._conn.execute(
            """
            INSERT OR REPLACE INTO speculative_drafts
                (draft_id, logical_id, upstream_stubs, proof_body, source_sha256,
                 capability, signed_receipt, draft_status, updated_at_ms)
            VALUES (?, ?, ?, ?, ?, 'lean4:l1-draft', NULL, ?, ?)
            """,
            (draft_id, logical_id, stubs_json, proof_body, source_sha, draft_status, _now_ms()),
        )

    def invalidate_dependents_of_stub(self, stub_id: str) -> list[str]:
        """Mark a modified stub invalidated and cascade `stale_upstream` to all drafts referencing it."""
        now = _now_ms()
        self._conn.execute(
            "UPDATE interface_stubs SET status = 'invalidated', updated_at_ms = ? WHERE stub_id = ?",
            (now, stub_id),
        )
        rows = self._conn.execute(
            "SELECT draft_id, logical_id, upstream_stubs FROM speculative_drafts WHERE draft_status != 'stale_upstream'"
        ).fetchall()
        affected_logical: list[str] = []
        for row in rows:
            stubs = json.loads(row["upstream_stubs"])
            if stub_id in stubs:
                self._conn.execute(
                    "UPDATE speculative_drafts SET draft_status = 'stale_upstream', updated_at_ms = ? WHERE draft_id = ?",
                    (now, row["draft_id"]),
                )
                affected_logical.append(row["logical_id"])
        return affected_logical

    def discharge_stub_and_find_promotable(self, stub_id: str) -> list[dict]:
        """Mark a stub discharged (formally proved) and return drafts whose upstream stubs are all discharged."""
        now = _now_ms()
        self._conn.execute(
            "UPDATE interface_stubs SET status = 'discharged', updated_at_ms = ? WHERE stub_id = ?",
            (now, stub_id),
        )
        discharged = {
            r["stub_id"]
            for r in self._conn.execute(
                "SELECT stub_id FROM interface_stubs WHERE status = 'discharged'"
            ).fetchall()
        }
        ready: list[dict] = []
        rows = self._conn.execute(
            "SELECT * FROM speculative_drafts WHERE draft_status = 'draft_passed'"
        ).fetchall()
        for row in rows:
            needed = set(json.loads(row["upstream_stubs"]))
            if needed <= discharged:
                ready.append(dict(row))
        return ready
