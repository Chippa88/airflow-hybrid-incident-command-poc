"""Unit and API tests proving strict read-only guardrails cannot be bypassed."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.airflow_client import (
    MockAirflowClient,
    ReadOnlyHttpAirflowClient,
    ReadOnlyViolationError,
    assert_read_only,
)


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE", "post", "patch"])
def test_assert_read_only_blocks_non_get_verbs(method: str) -> None:
    with pytest.raises(ReadOnlyViolationError) as exc_info:
        assert_read_only(method, "/dags/ns_supply_chain_replenishment_dag/dagRuns")
    assert exc_info.value.method == method.upper()


@pytest.mark.parametrize(
    "path",
    [
        "/dags/ns_supply_chain_replenishment_dag/trigger",
        "/dags/ns_supply_chain_replenishment_dag/clearTaskInstances",
        "/dags/ns_supply_chain_replenishment_dag/clear",
        "/dags/ns_supply_chain_replenishment_dag/pause",
        "/dags/ns_supply_chain_replenishment_dag/unpause",
        "/dags/ns_supply_chain_replenishment_dag/set_state",
        "/dags/ns_supply_chain_replenishment_dag/delete",
    ],
)
def test_assert_read_only_blocks_mutating_paths_even_with_get(path: str) -> None:
    with pytest.raises(ReadOnlyViolationError):
        assert_read_only("GET", path)


def test_assert_read_only_allows_safe_get() -> None:
    assert_read_only("GET", "/dags")
    assert_read_only("get", "/dags/ns_supply_chain_replenishment_dag/dagRuns")


def test_mock_airflow_client_blocks_all_mutation_methods(mock_airflow: MockAirflowClient) -> None:
    dag_id = "ns_supply_chain_replenishment_dag"
    with pytest.raises(ReadOnlyViolationError):
        mock_airflow.trigger_dag_run(dag_id)
    with pytest.raises(ReadOnlyViolationError):
        mock_airflow.clear_task_instances(dag_id, ["validate_staging_schema"])
    with pytest.raises(ReadOnlyViolationError):
        mock_airflow.pause_dag(dag_id)
    with pytest.raises(ReadOnlyViolationError):
        mock_airflow.unpause_dag(dag_id)
    with pytest.raises(ReadOnlyViolationError):
        mock_airflow.delete_dag_run(dag_id, "scheduled__2026-12-18T04:00:00+00:00")
    with pytest.raises(ReadOnlyViolationError):
        mock_airflow.request("POST", f"/dags/{dag_id}/dagRuns")


def test_http_airflow_client_blocks_mutation_before_network() -> None:
    client = ReadOnlyHttpAirflowClient(base_url="http://127.0.0.1:9999/api/v1")
    with pytest.raises(ReadOnlyViolationError):
        client.request("PATCH", "/dags/ns_finance_gl_close_dag")


@pytest.mark.parametrize(
    "method,path",
    [
        ("POST", "/api/v1/dags/ns_supply_chain_replenishment_dag/trigger"),
        ("POST", "/api/v1/dags/ns_supply_chain_replenishment_dag/clear"),
        ("PATCH", "/api/v1/dags/ns_supply_chain_replenishment_dag"),
        ("PUT", "/api/v1/dags/ns_supply_chain_replenishment_dag"),
        ("DELETE", "/api/v1/dags/ns_supply_chain_replenishment_dag/runs/123"),
    ],
)
def test_api_middleware_blocks_mutations_with_403_and_audits(
    api_client: TestClient, method: str, path: str
) -> None:
    resp = api_client.request(method, path, headers={"X-Actor": "sec-tester"})
    assert resp.status_code == 403
    body = resp.json()
    assert body["error"] == "read_only_violation"
    assert body["method"] == method

    audit = api_client.get("/api/v1/audit", params={"outcome": "blocked_read_only"}).json()
    assert audit["total_count"] >= 1
    assert audit["entries"][0]["action"] == "blocked_mutation_attempt"
    assert audit["entries"][0]["actor"] == "sec-tester"
