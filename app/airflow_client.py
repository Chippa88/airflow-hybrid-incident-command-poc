"""Strict Read-Only Apache Airflow Client Adapter.

Security invariant:
- ONLY HTTP GET is permitted against Airflow endpoints.
- Any POST, PUT, PATCH, DELETE, or mutating Airflow action (trigger, clear, pause,
  unpause, patch, delete, set_state) immediately raises ReadOnlyViolationError.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from typing import Any

import httpx

from app.models import DagRun, DagSummary, HybridLineageRecord
from app.simulator import SyntheticAirflowSimulator, SyntheticDagCatalogEntry

ALLOWED_AIRFLOW_METHODS: frozenset[str] = frozenset({"GET"})

FORBIDDEN_AIRFLOW_PATH_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"/trigger\b", re.IGNORECASE),
    re.compile(r"/clearTaskInstances\b", re.IGNORECASE),
    re.compile(r"/clear\b", re.IGNORECASE),
    re.compile(r"/pause\b", re.IGNORECASE),
    re.compile(r"/unpause\b", re.IGNORECASE),
    re.compile(r"/set_state\b", re.IGNORECASE),
    re.compile(r"/updateTaskInstancesState\b", re.IGNORECASE),
    re.compile(r"/delete\b", re.IGNORECASE),
)


class ReadOnlyViolationError(PermissionError):
    """Raised whenever code attempts a non-GET or mutating operation against Airflow."""

    def __init__(self, method: str, path: str, reason: str) -> None:
        self.method = method.upper()
        self.path = path
        self.reason = reason
        super().__init__(f"Read-only guardrail blocked {self.method} {self.path}: {self.reason}")


def assert_read_only(method: str, path: str) -> None:
    """Enforce strict read-only Airflow access. Raises ReadOnlyViolationError on any mutation."""
    normalized_method = method.strip().upper()
    if normalized_method not in ALLOWED_AIRFLOW_METHODS:
        raise ReadOnlyViolationError(
            normalized_method,
            path,
            f"HTTP method '{normalized_method}' is forbidden; only GET is allowed against Airflow.",
        )
    for pattern in FORBIDDEN_AIRFLOW_PATH_PATTERNS:
        if pattern.search(path):
            raise ReadOnlyViolationError(
                normalized_method,
                path,
                f"Airflow path '{path}' matches forbidden mutating action pattern '{pattern.pattern}'.",
            )


class BaseReadOnlyAirflowClient(ABC):
    """Abstract read-only Airflow adapter with explicit blocked mutation hooks."""

    mode: str = "mock"

    def request(self, method: str, path: str, **kwargs: Any) -> Any:
        """Low-level guarded request entrypoint. Always enforces read-only invariant first."""
        assert_read_only(method, path)
        return self._execute_get(path, **kwargs)

    @abstractmethod
    def _execute_get(self, path: str, **kwargs: Any) -> Any:
        """Perform an already-validated GET operation."""

    def trigger_dag_run(self, dag_id: str, conf: dict[str, Any] | None = None) -> None:
        assert_read_only("POST", f"/dags/{dag_id}/dagRuns")

    def clear_task_instances(self, dag_id: str, task_ids: list[str]) -> None:
        assert_read_only("POST", f"/dags/{dag_id}/clearTaskInstances")

    def pause_dag(self, dag_id: str) -> None:
        assert_read_only("PATCH", f"/dags/{dag_id}")

    def unpause_dag(self, dag_id: str) -> None:
        assert_read_only("PATCH", f"/dags/{dag_id}/unpause")

    def delete_dag_run(self, dag_id: str, run_id: str) -> None:
        assert_read_only("DELETE", f"/dags/{dag_id}/dagRuns/{run_id}")

    @abstractmethod
    def list_dags(
        self,
        *,
        state: str | None = None,
        domain: str | None = None,
        has_sla_miss: bool | None = None,
    ) -> list[DagSummary]:
        ...

    @abstractmethod
    def get_catalog_entry(self, dag_id: str) -> SyntheticDagCatalogEntry | None:
        ...

    @abstractmethod
    def list_dag_runs(self, dag_id: str, *, state: str | None = None) -> list[DagRun] | None:
        ...

    @abstractmethod
    def get_dag_run(self, dag_id: str, run_id: str | None = None) -> DagRun | None:
        ...

    @abstractmethod
    def get_hybrid_lineage(self, dag_id: str, run_id: str | None = None) -> HybridLineageRecord | None:
        ...

    @abstractmethod
    def list_all_lineages(self) -> list[HybridLineageRecord]:
        ...


class MockAirflowClient(BaseReadOnlyAirflowClient):
    """Local mock-mode read-only Airflow client backed by SyntheticAirflowSimulator."""

    mode: str = "mock"

    def __init__(self, seed: int = 20261218) -> None:
        self.simulator = SyntheticAirflowSimulator(seed=seed)

    def _execute_get(self, path: str, **kwargs: Any) -> dict[str, Any]:
        return {"status": "ok", "mode": "mock", "method": "GET", "path": path}

    def list_dags(
        self,
        *,
        state: str | None = None,
        domain: str | None = None,
        has_sla_miss: bool | None = None,
    ) -> list[DagSummary]:
        assert_read_only("GET", "/dags")
        return self.simulator.list_dags(state=state, domain=domain, has_sla_miss=has_sla_miss)

    def get_catalog_entry(self, dag_id: str) -> SyntheticDagCatalogEntry | None:
        assert_read_only("GET", f"/dags/{dag_id}")
        return self.simulator.get_catalog_entry(dag_id)

    def list_dag_runs(self, dag_id: str, *, state: str | None = None) -> list[DagRun] | None:
        assert_read_only("GET", f"/dags/{dag_id}/dagRuns")
        return self.simulator.list_dag_runs(dag_id, state=state)

    def get_dag_run(self, dag_id: str, run_id: str | None = None) -> DagRun | None:
        target = f"/dags/{dag_id}/dagRuns/{run_id or 'latest'}"
        assert_read_only("GET", target)
        return self.simulator.get_dag_run(dag_id, run_id=run_id)

    def get_hybrid_lineage(self, dag_id: str, run_id: str | None = None) -> HybridLineageRecord | None:
        assert_read_only("GET", f"/dags/{dag_id}/lineage")
        return self.simulator.build_hybrid_lineage(dag_id, run_id=run_id)

    def list_all_lineages(self) -> list[HybridLineageRecord]:
        assert_read_only("GET", "/dags/lineage")
        return self.simulator.list_all_lineages()


class ReadOnlyHttpAirflowClient(MockAirflowClient):
    """Live HTTP read-only client skeleton enforcing GET-only via httpx."""

    mode: str = "live_readonly"

    def __init__(self, base_url: str, timeout_seconds: float = 10.0, seed: int = 20261218) -> None:
        super().__init__(seed=seed)
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds

    def _execute_get(self, path: str, **kwargs: Any) -> Any:
        assert_read_only("GET", path)
        url = f"{self.base_url}/{path.lstrip('/')}"
        with httpx.Client(timeout=self.timeout_seconds) as client:
            resp = client.get(url, params=kwargs.get("params"))
            resp.raise_for_status()
            return resp.json()
