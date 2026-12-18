"""End-to-end FastAPI endpoint and audit-trail integration tests."""

from __future__ import annotations

from fastapi.testclient import TestClient


def test_health_endpoint(api_client: TestClient) -> None:
    resp = api_client.get("/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "ok"
    assert data["mock_mode"] is True
    assert data["read_only_enforced"] is True
    assert data["sqlite_audit_status"] == "ok"
    assert data["monitored_dag_count"] == 6
    assert resp.headers["X-Airflow-Mode"] == "READ-ONLY"


def test_list_dags_and_filters(api_client: TestClient) -> None:
    resp = api_client.get("/api/v1/dags", headers={"X-Actor": "ops-lead"})
    assert resp.status_code == 200
    data = resp.json()
    assert data["organization"] == "Northstar Retail & Logistics"
    assert data["kpis"]["total_dags"] == 6
    assert data["kpis"]["failed_dags"] == 2
    assert data["kpis"]["retrying_dags"] == 1
    assert data["kpis"]["sla_misses"] == 3

    failed_only = api_client.get("/api/v1/dags", params={"state": "failed"}).json()
    assert len(failed_only["dags"]) == 2

    finance_only = api_client.get("/api/v1/dags", params={"domain": "finance_close"}).json()
    assert len(finance_only["dags"]) == 1
    assert finance_only["dags"][0]["dag_id"] == "ns_finance_gl_close_dag"


def test_dag_runs_and_404_handling(api_client: TestClient) -> None:
    resp = api_client.get("/api/v1/dags/ns_logistics_carrier_dispatch_dag/runs")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["runs"]) == 3
    assert data["runs"][0]["state"] == "failed"

    missing = api_client.get("/api/v1/dags/does_not_exist/runs")
    assert missing.status_code == 404


def test_hybrid_lineage_endpoints(api_client: TestClient) -> None:
    all_resp = api_client.get("/api/v1/lineage/hybrid")
    assert all_resp.status_code == 200
    assert all_resp.json()["count"] == 6

    single_resp = api_client.get("/api/v1/lineage/hybrid/ns_supply_chain_replenishment_dag")
    assert single_resp.status_code == 200
    body = single_resp.json()
    assert body["overall_health"] == "critical"
    assert body["bottleneck_stage"] == "mainframe_jes_job"


def test_evidence_capture_incident_brief_and_full_audit_trail(api_client: TestClient) -> None:
    ev_resp = api_client.post(
        "/api/v1/evidence/capture",
        json={
            "dag_id": "ns_supply_chain_replenishment_dag",
            "actor": "commander-01",
            "include_logs": True,
        },
    )
    assert ev_resp.status_code == 200
    ev = ev_resp.json()
    assert ev["read_only_verified"] is True
    assert ev["airflow_methods_used"] == ["GET"]
    assert ev["bundle_id"].startswith("evd-")
    assert "NSPR010J" in ev["markdown_report"]

    br_resp = api_client.post(
        "/api/v1/incidents/brief",
        json={
            "dag_id": "ns_logistics_carrier_dispatch_dag",
            "actor": "commander-01",
        },
    )
    assert br_resp.status_code == 200
    br = br_resp.json()
    assert br["severity"] == "SEV-1"
    assert br["brief_id"].startswith("inc-")
    assert "AirflowSensorTimeout" in br["markdown_document"]

    audit_resp = api_client.get("/api/v1/audit")
    assert audit_resp.status_code == 200
    audit = audit_resp.json()
    actions = {e["action"] for e in audit["entries"]}
    assert "capture_evidence" in actions
    assert "generate_incident_brief" in actions
    assert all(len(e["payload_hash"]) == 64 for e in audit["entries"])
