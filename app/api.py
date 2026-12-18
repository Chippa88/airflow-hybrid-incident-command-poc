"""FastAPI Read-Only REST API Backend for Hybrid Airflow Incident Command."""

from __future__ import annotations

import uuid
from typing import Literal

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from app.airflow_client import (
    BaseReadOnlyAirflowClient,
    MockAirflowClient,
    ReadOnlyHttpAirflowClient,
    ReadOnlyViolationError,
)
from app.audit import AuditTrailStore
from app.config import Settings, load_settings
from app.evidence import build_evidence_bundle
from app.incident_brief import build_incident_brief
from app.models import (
    AuditLogResponse,
    DagListResponse,
    DagRunsResponse,
    EvidenceBundle,
    EvidenceCaptureRequest,
    HealthResponse,
    HybridLineageRecord,
    HybridLineageResponse,
    IncidentBriefRequest,
    IncidentBriefResponse,
)

# Strictly allowlisted POST paths that ONLY generate read-only local artifacts (never mutate Airflow).
ALLOWED_READONLY_POST_PATHS: frozenset[str] = frozenset(
    {
        "/api/v1/evidence/capture",
        "/api/v1/incidents/brief",
    }
)


def _extract_actor(header_actor: str | None) -> str:
    cleaned = (header_actor or "").strip()
    return cleaned[:64] if cleaned else "incident-commander"


def create_app(
    *,
    settings: Settings | None = None,
    airflow_client: BaseReadOnlyAirflowClient | None = None,
    audit_store: AuditTrailStore | None = None,
) -> FastAPI:
    """Create and wire the FastAPI read-only observability & incident-command service."""
    cfg = settings or load_settings()
    store = audit_store or AuditTrailStore(cfg.audit_db_path)

    if airflow_client is not None:
        client = airflow_client
    elif cfg.mock_mode:
        client = MockAirflowClient(seed=cfg.simulator_seed)
    else:
        client = ReadOnlyHttpAirflowClient(
            base_url=cfg.airflow_base_url, seed=cfg.simulator_seed
        )

    app = FastAPI(
        title="Northstar Hybrid Airflow Incident-Command API (Read-Only)",
        version=cfg.version,
        description=(
            "Strictly read-only Apache Airflow + z/OS Mainframe batch observability, "
            "automated evidence capture, AI-ready incident brief generation, and "
            "append-only SQLite audit logging."
        ),
    )
    app.state.settings = cfg
    app.state.airflow_client = client
    app.state.audit_store = store

    @app.exception_handler(ReadOnlyViolationError)
    async def readonly_violation_handler(
        request: Request, exc: ReadOnlyViolationError
    ) -> JSONResponse:
        request_id = getattr(request.state, "request_id", f"req-{uuid.uuid4().hex[:10]}")
        actor = _extract_actor(request.headers.get("X-Actor"))
        store.record(
            actor=actor,
            action="blocked_mutation_attempt",
            request_id=request_id,
            outcome="blocked_read_only",
            target_dag_id=None,
            payload={"method": exc.method, "path": exc.path, "reason": exc.reason},
            metadata={"source": "airflow_client_guardrail"},
        )
        return JSONResponse(
            status_code=403,
            content={
                "error": "read_only_violation",
                "detail": str(exc),
                "method": exc.method,
                "path": exc.path,
                "request_id": request_id,
            },
        )

    @app.middleware("http")
    async def readonly_api_guardrail_middleware(request: Request, call_next):
        """Block any mutating HTTP verb or Airflow write proxy attempt at the API edge."""
        request_id = request.headers.get("X-Request-Id") or f"req-{uuid.uuid4().hex[:10]}"
        request.state.request_id = request_id
        method = request.method.upper()
        path = request.url.path

        if path.startswith("/api/"):
            blocked_reason: str | None = None
            if method in {"PUT", "PATCH", "DELETE"}:
                blocked_reason = (
                    f"HTTP {method} is forbidden on read-only incident-command API."
                )
            elif method == "POST" and path not in ALLOWED_READONLY_POST_PATHS:
                blocked_reason = (
                    f"POST {path} is forbidden; only read-only artifact endpoints "
                    f"{sorted(ALLOWED_READONLY_POST_PATHS)} are permitted."
                )

            if blocked_reason is not None:
                actor = _extract_actor(request.headers.get("X-Actor"))
                store.record(
                    actor=actor,
                    action="blocked_mutation_attempt",
                    request_id=request_id,
                    outcome="blocked_read_only",
                    target_dag_id=None,
                    payload={"method": method, "path": path, "reason": blocked_reason},
                    metadata={"source": "api_edge_middleware"},
                )
                return JSONResponse(
                    status_code=403,
                    content={
                        "error": "read_only_violation",
                        "detail": blocked_reason,
                        "method": method,
                        "path": path,
                        "request_id": request_id,
                    },
                )

        response = await call_next(request)
        response.headers["X-Request-Id"] = request_id
        response.headers["X-Airflow-Mode"] = "READ-ONLY"
        return response

    @app.get("/health", response_model=HealthResponse, tags=["system"])
    def get_health() -> HealthResponse:
        db_ok, row_count = store.health_check()
        dags = client.list_dags()
        return HealthResponse(
            status="ok" if db_ok else "degraded",
            service=cfg.service_name,
            version=cfg.version,
            organization=cfg.organization,
            mock_mode=cfg.mock_mode,
            read_only_enforced=True,
            sqlite_audit_status="ok" if db_ok else "error",
            audit_row_count=row_count,
            monitored_dag_count=len(dags),
        )

    @app.get("/api/v1/dags", response_model=DagListResponse, tags=["observability"])
    def list_dags(
        request: Request,
        state: str | None = Query(default=None, description="Filter by latest DAG run state"),
        domain: str | None = Query(default=None, description="Filter by business domain"),
        has_sla_miss: bool | None = Query(default=None, description="Filter by latest SLA miss flag"),
        x_actor: str | None = Header(default=None, alias="X-Actor"),
    ) -> DagListResponse:
        dags = client.list_dags(state=state, domain=domain, has_sla_miss=has_sla_miss)
        all_dags = client.list_dags()
        kpis = {
            "total_dags": len(all_dags),
            "healthy_dags": sum(1 for d in all_dags if d.latest_state == "success"),
            "failed_dags": sum(1 for d in all_dags if d.latest_state == "failed"),
            "retrying_dags": sum(1 for d in all_dags if d.latest_state == "up_for_retry"),
            "sla_misses": sum(1 for d in all_dags if d.latest_sla_missed),
            "mainframe_anomalies": sum(
                1 for d in all_dags if d.mainframe_trigger_status != "delivered"
            ),
        }
        mode_val: Literal["mock", "live_readonly"] = (
            "mock" if client.mode == "mock" else "live_readonly"
        )
        resp = DagListResponse(
            organization=cfg.organization,
            mode=mode_val,
            read_only_enforced=True,
            kpis=kpis,
            dags=dags,
        )
        store.record(
            actor=_extract_actor(x_actor),
            action="list_dags",
            request_id=request.state.request_id,
            outcome="allowed",
            target_dag_id=None,
            payload={"filters": {"state": state, "domain": domain, "has_sla_miss": has_sla_miss}, "count": len(dags)},
            metadata={"airflow_method": "GET"},
        )
        return resp

    @app.get("/api/v1/dags/{dag_id}/runs", response_model=DagRunsResponse, tags=["observability"])
    def list_dag_runs(
        dag_id: str,
        request: Request,
        state: str | None = Query(default=None, description="Filter runs by state"),
        x_actor: str | None = Header(default=None, alias="X-Actor"),
    ) -> DagRunsResponse:
        entry = client.get_catalog_entry(dag_id)
        runs = client.list_dag_runs(dag_id, state=state)
        if entry is None or runs is None:
            store.record(
                actor=_extract_actor(x_actor),
                action="list_dag_runs",
                request_id=request.state.request_id,
                outcome="not_found",
                target_dag_id=dag_id,
                payload={"dag_id": dag_id, "state": state},
                metadata={"airflow_method": "GET"},
            )
            raise HTTPException(status_code=404, detail=f"DAG '{dag_id}' not found.")

        resp = DagRunsResponse(
            dag_id=entry.dag_id,
            domain=entry.domain,
            owner_team=entry.owner_team,
            business_consumer=entry.business_consumer,
            runs=runs,
        )
        store.record(
            actor=_extract_actor(x_actor),
            action="list_dag_runs",
            request_id=request.state.request_id,
            outcome="allowed",
            target_dag_id=dag_id,
            payload={"dag_id": dag_id, "state": state, "run_count": len(runs)},
            metadata={"airflow_method": "GET"},
        )
        return resp

    @app.get("/api/v1/lineage/hybrid", response_model=HybridLineageResponse, tags=["lineage"])
    def get_all_hybrid_lineage(
        request: Request,
        x_actor: str | None = Header(default=None, alias="X-Actor"),
    ) -> HybridLineageResponse:
        lineages = client.list_all_lineages()
        resp = HybridLineageResponse(
            organization=cfg.organization,
            count=len(lineages),
            lineages=lineages,
        )
        store.record(
            actor=_extract_actor(x_actor),
            action="get_hybrid_lineage",
            request_id=request.state.request_id,
            outcome="allowed",
            target_dag_id=None,
            payload={"count": len(lineages)},
            metadata={"airflow_method": "GET"},
        )
        return resp

    @app.get(
        "/api/v1/lineage/hybrid/{dag_id}",
        response_model=HybridLineageRecord,
        tags=["lineage"],
    )
    def get_dag_hybrid_lineage(
        dag_id: str,
        request: Request,
        run_id: str | None = Query(default=None),
        x_actor: str | None = Header(default=None, alias="X-Actor"),
    ) -> HybridLineageRecord:
        lineage = client.get_hybrid_lineage(dag_id, run_id=run_id)
        if lineage is None:
            store.record(
                actor=_extract_actor(x_actor),
                action="get_hybrid_lineage",
                request_id=request.state.request_id,
                outcome="not_found",
                target_dag_id=dag_id,
                payload={"dag_id": dag_id, "run_id": run_id},
                metadata={"airflow_method": "GET"},
            )
            raise HTTPException(
                status_code=404,
                detail=f"Hybrid lineage not found for DAG '{dag_id}' (run_id={run_id}).",
            )
        store.record(
            actor=_extract_actor(x_actor),
            action="get_hybrid_lineage",
            request_id=request.state.request_id,
            outcome="allowed",
            target_dag_id=dag_id,
            payload={"dag_id": dag_id, "run_id": lineage.run_id, "overall_health": lineage.overall_health},
            metadata={"airflow_method": "GET"},
        )
        return lineage

    @app.post(
        "/api/v1/evidence/capture",
        response_model=EvidenceBundle,
        tags=["incident-command"],
    )
    def capture_evidence(
        body: EvidenceCaptureRequest,
        request: Request,
        x_actor: str | None = Header(default=None, alias="X-Actor"),
    ) -> EvidenceBundle:
        actor = _extract_actor(x_actor or body.actor)
        entry = client.get_catalog_entry(body.dag_id)
        run = client.get_dag_run(body.dag_id, run_id=body.run_id)
        lineage = client.get_hybrid_lineage(body.dag_id, run_id=body.run_id)

        if entry is None or run is None or lineage is None:
            store.record(
                actor=actor,
                action="capture_evidence",
                request_id=request.state.request_id,
                outcome="not_found",
                target_dag_id=body.dag_id,
                payload=body.model_dump(),
                metadata={"airflow_method": "GET"},
            )
            raise HTTPException(
                status_code=404,
                detail=f"Unable to capture evidence: DAG '{body.dag_id}' or run '{body.run_id}' not found.",
            )

        bundle = build_evidence_bundle(
            organization=cfg.organization,
            actor=actor,
            entry=entry,
            run=run,
            lineage=lineage,
            include_logs=body.include_logs,
        )
        store.record(
            actor=actor,
            action="capture_evidence",
            request_id=request.state.request_id,
            outcome="allowed",
            target_dag_id=body.dag_id,
            payload={
                "bundle_id": bundle.bundle_id,
                "run_id": run.run_id,
                "sha256_hash": bundle.sha256_hash,
                "include_logs": body.include_logs,
            },
            metadata={"airflow_method": "GET", "read_only_verified": True},
        )
        return bundle

    @app.post(
        "/api/v1/incidents/brief",
        response_model=IncidentBriefResponse,
        tags=["incident-command"],
    )
    def generate_incident_brief(
        body: IncidentBriefRequest,
        request: Request,
        x_actor: str | None = Header(default=None, alias="X-Actor"),
    ) -> IncidentBriefResponse:
        actor = _extract_actor(x_actor or body.actor)
        entry = client.get_catalog_entry(body.dag_id)
        run = client.get_dag_run(body.dag_id, run_id=body.run_id)
        lineage = client.get_hybrid_lineage(body.dag_id, run_id=body.run_id)

        if entry is None or run is None or lineage is None:
            store.record(
                actor=actor,
                action="generate_incident_brief",
                request_id=request.state.request_id,
                outcome="not_found",
                target_dag_id=body.dag_id,
                payload=body.model_dump(),
                metadata={"airflow_method": "GET"},
            )
            raise HTTPException(
                status_code=404,
                detail=f"Unable to generate incident brief: DAG '{body.dag_id}' or run '{body.run_id}' not found.",
            )

        brief = build_incident_brief(
            organization=cfg.organization,
            entry=entry,
            run=run,
            lineage=lineage,
            severity_override=body.severity_override,
        )
        store.record(
            actor=actor,
            action="generate_incident_brief",
            request_id=request.state.request_id,
            outcome="allowed",
            target_dag_id=body.dag_id,
            payload={
                "brief_id": brief.brief_id,
                "run_id": run.run_id,
                "severity": brief.severity,
                "sha256_hash": brief.sha256_hash,
            },
            metadata={"airflow_method": "GET", "read_only_verified": True},
        )
        return brief

    @app.get("/api/v1/audit", response_model=AuditLogResponse, tags=["audit"])
    def list_audit_entries(
        action: str | None = Query(default=None),
        target_dag_id: str | None = Query(default=None),
        outcome: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> AuditLogResponse:
        total, entries = store.query(
            action=action,
            target_dag_id=target_dag_id,
            outcome=outcome,
            limit=limit,
        )
        return AuditLogResponse(
            total_count=total,
            returned_count=len(entries),
            entries=entries,
        )

    return app


app = create_app()
