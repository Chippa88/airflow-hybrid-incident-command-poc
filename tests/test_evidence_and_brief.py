"""Tests for automated evidence capture bundle & AI-ready incident brief generator."""

from __future__ import annotations

from app.evidence import build_evidence_bundle
from app.incident_brief import build_incident_brief
from app.simulator import SyntheticAirflowSimulator


def test_evidence_bundle_completeness_and_hash_stability() -> None:
    sim = SyntheticAirflowSimulator(seed=20261218)
    dag_id = "ns_supply_chain_replenishment_dag"
    entry = sim.get_catalog_entry(dag_id)
    run = sim.get_dag_run(dag_id)
    lineage = sim.build_hybrid_lineage(dag_id)
    assert entry and run and lineage

    b1 = build_evidence_bundle(
        organization="Northstar Retail & Logistics",
        actor="ic-lead",
        entry=entry,
        run=run,
        lineage=lineage,
        include_logs=True,
    )
    b2 = build_evidence_bundle(
        organization="Northstar Retail & Logistics",
        actor="ic-lead",
        entry=entry,
        run=run,
        lineage=lineage,
        include_logs=True,
    )

    assert b1.read_only_verified is True
    assert b1.airflow_methods_used == ["GET"]
    assert b1.sha256_hash == b2.sha256_hash
    assert "ABEND S0C7" in b1.markdown_report
    assert "RowCountContractError" in b1.markdown_report

    b_nologs = build_evidence_bundle(
        organization="Northstar Retail & Logistics",
        actor="ic-lead",
        entry=entry,
        run=run,
        lineage=lineage,
        include_logs=False,
    )
    assert b_nologs.sha256_hash != b1.sha256_hash
    assert "RowCountContractError" not in b_nologs.markdown_report


def test_incident_brief_structure_and_ai_ready_sections() -> None:
    sim = SyntheticAirflowSimulator(seed=20261218)
    dag_id = "ns_supply_chain_replenishment_dag"
    entry = sim.get_catalog_entry(dag_id)
    run = sim.get_dag_run(dag_id)
    lineage = sim.build_hybrid_lineage(dag_id)
    assert entry and run and lineage

    brief = build_incident_brief(
        organization="Northstar Retail & Logistics",
        entry=entry,
        run=run,
        lineage=lineage,
    )
    assert brief.severity == "SEV-1"
    assert brief.blast_radius["sla_missed"] is True
    assert brief.mainframe_trigger_context["return_code"] == "ABEND S0C7"
    assert len(brief.failing_tasks) >= 1
    assert len(brief.timeline) >= 3
    assert len(brief.recommended_readonly_triage_steps) >= 3
    assert "READ-ONLY" in brief.ai_copilot_prompt_block
    for section in (
        "## Executive Summary",
        "## Blast Radius & Business Impact",
        "## Hybrid Mainframe Trigger Context",
        "## Chronological Timeline (UTC)",
        "## Recommended Read-Only Triage Next Steps",
        "## AI Copilot Prompt Context Block",
    ):
        assert section in brief.markdown_document
