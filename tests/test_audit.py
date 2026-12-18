"""Tests for append-only SQLite audit-trail storage and immutability triggers."""

from __future__ import annotations

import sqlite3
import pytest

from app.audit import AuditTrailStore, compute_payload_hash


def test_audit_store_records_and_queries_newest_first(audit_store: AuditTrailStore) -> None:
    e1 = audit_store.record(
        actor="alice",
        action="list_dags",
        request_id="req-1",
        outcome="allowed",
        payload={"count": 6},
    )
    e2 = audit_store.record(
        actor="bob",
        action="capture_evidence",
        request_id="req-2",
        outcome="allowed",
        target_dag_id="ns_supply_chain_replenishment_dag",
        payload={"bundle_id": "evd-123"},
    )

    total, entries = audit_store.query(limit=10)
    assert total == 2
    assert entries[0].id == e2.id
    assert entries[1].id == e1.id
    assert len(e2.payload_hash) == 64

    filtered_total, filtered = audit_store.query(action="capture_evidence")
    assert filtered_total == 1
    assert filtered[0].target_dag_id == "ns_supply_chain_replenishment_dag"


def test_audit_store_enforces_append_only_triggers(audit_store: AuditTrailStore) -> None:
    entry = audit_store.record(
        actor="alice",
        action="list_dags",
        request_id="req-immut",
        outcome="allowed",
        payload={"k": "v"},
    )
    conn = sqlite3.connect(str(audit_store.db_path))
    try:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("UPDATE audit_log SET outcome = 'tampered' WHERE id = ?", (entry.id,))
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM audit_log WHERE id = ?", (entry.id,))
    finally:
        conn.close()


def test_compute_payload_hash_is_canonical() -> None:
    h1 = compute_payload_hash({"b": 2, "a": 1})
    h2 = compute_payload_hash({"a": 1, "b": 2})
    assert h1 == h2
    assert len(h1) == 64
