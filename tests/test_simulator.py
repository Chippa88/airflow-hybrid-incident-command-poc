"""Tests for deterministic synthetic Northstar Retail & Logistics simulator."""

from __future__ import annotations

from app.simulator import SyntheticAirflowSimulator


def test_simulator_is_deterministic_for_same_seed() -> None:
    sim_a = SyntheticAirflowSimulator(seed=20261218)
    sim_b = SyntheticAirflowSimulator(seed=20261218)

    dags_a = [d.model_dump() for d in sim_a.list_dags()]
    dags_b = [d.model_dump() for d in sim_b.list_dags()]
    assert dags_a == dags_b

    runs_a = [r.model_dump() for r in sim_a.list_dag_runs("ns_store_inventory_snapshot_dag") or []]
    runs_b = [r.model_dump() for r in sim_b.list_dag_runs("ns_store_inventory_snapshot_dag") or []]
    assert runs_a == runs_b


def test_simulator_covers_required_failure_and_healthy_scenarios() -> None:
    sim = SyntheticAirflowSimulator(seed=20261218)
    dags = {d.dag_id: d for d in sim.list_dags()}
    assert len(dags) == 6

    # Supply chain: S0C7 abend -> failed + SLA miss
    sc = dags["ns_supply_chain_replenishment_dag"]
    assert sc.latest_state == "failed"
    assert sc.mainframe_return_code == "ABEND S0C7"
    assert sc.mainframe_trigger_status == "abend"
    assert sc.latest_sla_missed is True

    # Finance close: delayed trigger + retrying task
    fin = dags["ns_finance_gl_close_dag"]
    assert fin.latest_state == "up_for_retry"
    assert fin.mainframe_trigger_status == "delayed"
    assert fin.retrying_task_count == 1

    # Logistics: missing file -> sensor timeout -> failed
    log = dags["ns_logistics_carrier_dispatch_dag"]
    assert log.latest_state == "failed"
    assert log.mainframe_trigger_status == "missing"
    assert log.mainframe_return_code == "RC=0012"

    # Store inventory & BI marts: healthy
    assert dags["ns_store_inventory_snapshot_dag"].latest_state == "success"
    assert dags["ns_bi_executive_mart_refresh_dag"].latest_state == "success"


def test_hybrid_lineage_identifies_bottlenecks_accurately() -> None:
    sim = SyntheticAirflowSimulator(seed=20261218)
    sc_lin = sim.build_hybrid_lineage("ns_supply_chain_replenishment_dag")
    assert sc_lin is not None
    assert sc_lin.overall_health == "critical"
    assert sc_lin.bottleneck_stage == "mainframe_jes_job"
    assert len(sc_lin.nodes) == 5

    log_lin = sim.build_hybrid_lineage("ns_logistics_carrier_dispatch_dag")
    assert log_lin is not None
    assert log_lin.bottleneck_stage == "landing_artifact"

    inv_lin = sim.build_hybrid_lineage("ns_store_inventory_snapshot_dag")
    assert inv_lin is not None
    assert inv_lin.overall_health == "healthy"
    assert inv_lin.bottleneck_stage is None
