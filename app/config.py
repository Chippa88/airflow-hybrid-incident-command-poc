"""Runtime configuration for the Hybrid Airflow Incident-Command POC."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Application settings loaded from environment variables with safe local defaults."""

    service_name: str = "northstar-airflow-incident-command"
    version: str = "1.0.0"
    organization: str = "Northstar Retail & Logistics"
    mock_mode: bool = True
    read_only_enforced: bool = True
    audit_db_path: Path = Path("data/audit.db")
    airflow_base_url: str = "http://airflow-readonly.internal:8080/api/v1"
    api_base_url: str = "http://127.0.0.1:8000"
    simulator_seed: int = 20261218


def load_settings() -> Settings:
    """Build Settings from environment variables."""
    mock_raw = os.getenv("MOCK_MODE", "true").strip().lower()
    mock_mode = mock_raw not in {"0", "false", "no", "off"}
    audit_db = Path(os.getenv("AUDIT_DB_PATH", "data/audit.db"))
    seed_raw = os.getenv("SIMULATOR_SEED", "20261218").strip()
    try:
        seed = int(seed_raw)
    except ValueError:
        seed = 20261218

    return Settings(
        mock_mode=mock_mode,
        read_only_enforced=True,  # Immutable security invariant: always read-only.
        audit_db_path=audit_db,
        airflow_base_url=os.getenv(
            "AIRFLOW_BASE_URL", "http://airflow-readonly.internal:8080/api/v1"
        ),
        api_base_url=os.getenv("API_BASE_URL", "http://127.0.0.1:8000"),
        simulator_seed=seed,
    )
