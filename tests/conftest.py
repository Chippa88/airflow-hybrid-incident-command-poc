"""Shared pytest fixtures for isolated FastAPI + SQLite testing."""

from __future__ import annotations

from pathlib import Path
import pytest
from fastapi.testclient import TestClient

from app.airflow_client import MockAirflowClient
from app.api import create_app
from app.audit import AuditTrailStore
from app.config import Settings


@pytest.fixture()
def audit_store(tmp_path: Path) -> AuditTrailStore:
    return AuditTrailStore(tmp_path / "test_audit.db")


@pytest.fixture()
def mock_airflow() -> MockAirflowClient:
    return MockAirflowClient(seed=20261218)


@pytest.fixture()
def api_client(tmp_path: Path, audit_store: AuditTrailStore, mock_airflow: MockAirflowClient) -> TestClient:
    settings = Settings(
        mock_mode=True,
        read_only_enforced=True,
        audit_db_path=tmp_path / "test_audit.db",
        simulator_seed=20261218,
    )
    app = create_app(settings=settings, airflow_client=mock_airflow, audit_store=audit_store)
    return TestClient(app)
