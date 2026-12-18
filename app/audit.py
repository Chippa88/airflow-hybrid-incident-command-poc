"""Append-only SQLite audit-trail repository for every inspection and capture."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.models import AuditLogEntry


def compute_payload_hash(payload: Any) -> str:
    """Compute a deterministic SHA-256 hex digest for canonical JSON payloads."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class AuditTrailStore:
    """SQLite-backed append-only audit log with database-level immutability triggers."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS audit_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp_utc TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    action TEXT NOT NULL,
                    target_dag_id TEXT,
                    request_id TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    metadata_json TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_audit_log_timestamp
                    ON audit_log (timestamp_utc DESC);

                CREATE INDEX IF NOT EXISTS idx_audit_log_action
                    ON audit_log (action);

                CREATE INDEX IF NOT EXISTS idx_audit_log_dag
                    ON audit_log (target_dag_id);

                CREATE TRIGGER IF NOT EXISTS trg_audit_log_no_update
                BEFORE UPDATE ON audit_log
                BEGIN
                    SELECT RAISE(ABORT, 'audit_log is append-only and cannot be updated');
                END;

                CREATE TRIGGER IF NOT EXISTS trg_audit_log_no_delete
                BEFORE DELETE ON audit_log
                BEGIN
                    SELECT RAISE(ABORT, 'audit_log is append-only and cannot be deleted');
                END;
                """
            )

    def record(
        self,
        *,
        actor: str,
        action: str,
        request_id: str,
        outcome: str,
        payload: Any,
        target_dag_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> AuditLogEntry:
        """Append an immutable audit entry and return the persisted record."""
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        payload_hash = compute_payload_hash(payload)
        meta = metadata or {}
        meta_json = json.dumps(meta, sort_keys=True, default=str)

        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT INTO audit_log (
                    timestamp_utc, actor, action, target_dag_id,
                    request_id, outcome, payload_hash, metadata_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (ts, actor, action, target_dag_id, request_id, outcome, payload_hash, meta_json),
            )
            row_id = int(cursor.lastrowid)

        return AuditLogEntry(
            id=row_id,
            timestamp_utc=ts,
            actor=actor,
            action=action,
            target_dag_id=target_dag_id,
            request_id=request_id,
            outcome=outcome,
            payload_hash=payload_hash,
            metadata=meta,
        )

    def query(
        self,
        *,
        action: str | None = None,
        target_dag_id: str | None = None,
        outcome: str | None = None,
        limit: int = 100,
    ) -> tuple[int, list[AuditLogEntry]]:
        """Query audit rows newest-first with optional filters."""
        clauses: list[str] = []
        params: list[Any] = []
        if action:
            clauses.append("action = ?")
            params.append(action)
        if target_dag_id:
            clauses.append("target_dag_id = ?")
            params.append(target_dag_id)
        if outcome:
            clauses.append("outcome = ?")
            params.append(outcome)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        safe_limit = max(1, min(limit, 500))

        with self._connect() as conn:
            total_count = int(
                conn.execute(f"SELECT COUNT(*) FROM audit_log {where_sql}", params).fetchone()[0]
            )
            rows = conn.execute(
                f"""
                SELECT id, timestamp_utc, actor, action, target_dag_id,
                       request_id, outcome, payload_hash, metadata_json
                FROM audit_log
                {where_sql}
                ORDER BY id DESC
                LIMIT ?
                """,
                [*params, safe_limit],
            ).fetchall()

        entries = [
            AuditLogEntry(
                id=int(r["id"]),
                timestamp_utc=str(r["timestamp_utc"]),
                actor=str(r["actor"]),
                action=str(r["action"]),
                target_dag_id=r["target_dag_id"],
                request_id=str(r["request_id"]),
                outcome=str(r["outcome"]),
                payload_hash=str(r["payload_hash"]),
                metadata=json.loads(r["metadata_json"]) if r["metadata_json"] else {},
            )
            for r in rows
        ]
        return total_count, entries

    def health_check(self) -> tuple[bool, int]:
        """Verify SQLite connectivity and return total audit row count."""
        try:
            with self._connect() as conn:
                count = int(conn.execute("SELECT COUNT(*) FROM audit_log").fetchone()[0])
            return True, count
        except sqlite3.Error:
            return False, 0
