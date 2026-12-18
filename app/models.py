"""Typed Pydantic v2 models for hybrid mainframe-Airflow observability."""

from __future__ import annotations

from typing import Any, Literal
from pydantic import BaseModel, Field

DagState = Literal["success", "failed", "running", "up_for_retry", "queued"]
TaskState = Literal[
    "success",
    "failed",
    "running",
    "up_for_retry",
    "upstream_failed",
    "skipped",
    "queued",
]
TriggerStatus = Literal["delivered", "delayed", "abend", "missing"]
SeverityLevel = Literal["SEV-1", "SEV-2", "SEV-3", "INFO"]


class MainframeTriggerEvent(BaseModel):
    """Represents an upstream z/OS JES/JCL batch trigger feeding an Airflow DAG."""

    jes_job_name: str
    jes_job_id: str
    jcl_proc: str
    lpar: str
    dataset_name: str
    landing_uri: str
    transport: Literal["SFTP", "MQ_EVENT", "OBJECT_LANDING"]
    scheduled_utc: str
    completed_utc: str | None = None
    return_code: str
    status: TriggerStatus
    delay_minutes: int = 0
    record_count: int = 0
    expected_min_records: int = 0
    diagnostic_note: str


class TaskInstance(BaseModel):
    """Represents a single Airflow task execution within a DAG run."""

    task_id: str
    operator: str
    state: TaskState
    try_number: int = 1
    max_tries: int = 3
    start_utc: str | None = None
    end_utc: str | None = None
    duration_seconds: float | None = None
    upstream_task_ids: list[str] = Field(default_factory=list)
    log_excerpt: str = ""


class DagRun(BaseModel):
    """Represents a single Airflow DAG run correlated with its mainframe trigger."""

    run_id: str
    dag_id: str
    logical_date_utc: str
    start_utc: str
    end_utc: str | None = None
    state: DagState
    sla_missed: bool = False
    sla_target_utc: str
    trigger_type: Literal["mainframe_file_sensor", "mainframe_mq_event", "scheduled_hybrid"]
    mainframe_trigger: MainframeTriggerEvent
    tasks: list[TaskInstance]


class DagSummary(BaseModel):
    """Top-level DAG summary enriched with latest run and mainframe health."""

    dag_id: str
    domain: str
    owner_team: str
    schedule: str
    is_paused: bool = False
    description: str
    business_consumer: str
    criticality: Literal["tier_1", "tier_2", "tier_3"]
    latest_run_id: str
    latest_state: DagState
    latest_sla_missed: bool
    mainframe_job: str
    mainframe_return_code: str
    mainframe_trigger_status: TriggerStatus
    failed_task_count: int
    retrying_task_count: int


class DagListResponse(BaseModel):
    """Response model for GET /api/v1/dags."""

    organization: str
    mode: Literal["mock", "live_readonly"]
    read_only_enforced: bool = True
    kpis: dict[str, int]
    dags: list[DagSummary]


class DagRunsResponse(BaseModel):
    """Response model for GET /api/v1/dags/{dag_id}/runs."""

    dag_id: str
    domain: str
    owner_team: str
    business_consumer: str
    runs: list[DagRun]


class HybridLineageNode(BaseModel):
    """Single hop in a hybrid mainframe -> landing -> Airflow -> business lineage chain."""

    stage: Literal[
        "mainframe_jes_job",
        "landing_artifact",
        "airflow_sensor",
        "airflow_dag",
        "business_consumer",
    ]
    node_id: str
    label: str
    status: str
    details: dict[str, Any] = Field(default_factory=dict)


class HybridLineageRecord(BaseModel):
    """End-to-end hybrid lineage chain for a single DAG and its latest run."""

    dag_id: str
    domain: str
    run_id: str
    overall_health: Literal["healthy", "degraded", "critical"]
    bottleneck_stage: str | None = None
    bottleneck_summary: str | None = None
    nodes: list[HybridLineageNode]


class HybridLineageResponse(BaseModel):
    """Response model for GET /api/v1/lineage/hybrid."""

    organization: str
    count: int
    lineages: list[HybridLineageRecord]


class EvidenceCaptureRequest(BaseModel):
    """Request payload for POST /api/v1/evidence/capture (read-only against Airflow)."""

    dag_id: str = Field(..., min_length=1, max_length=128)
    run_id: str | None = Field(default=None, max_length=128)
    actor: str = Field(default="incident-commander", min_length=1, max_length=64)
    include_logs: bool = True


class EvidenceBundle(BaseModel):
    """Immutable read-only evidence snapshot captured from Airflow + mainframe lineage."""

    bundle_id: str
    captured_at_utc: str
    organization: str
    actor: str
    read_only_verified: bool = True
    airflow_methods_used: list[str] = Field(default_factory=lambda: ["GET"])
    dag_id: str
    domain: str
    owner_team: str
    business_consumer: str
    run: DagRun
    lineage: HybridLineageRecord
    sha256_hash: str
    markdown_report: str


class IncidentBriefRequest(BaseModel):
    """Request payload for POST /api/v1/incidents/brief."""

    dag_id: str = Field(..., min_length=1, max_length=128)
    run_id: str | None = Field(default=None, max_length=128)
    actor: str = Field(default="incident-commander", min_length=1, max_length=64)
    severity_override: SeverityLevel | None = None


class IncidentBriefResponse(BaseModel):
    """Structured AI-ready incident documentation template output."""

    brief_id: str
    generated_at_utc: str
    organization: str
    dag_id: str
    run_id: str
    severity: SeverityLevel
    title: str
    executive_summary: str
    blast_radius: dict[str, Any]
    mainframe_trigger_context: dict[str, Any]
    failing_tasks: list[dict[str, Any]]
    timeline: list[dict[str, str]]
    recommended_readonly_triage_steps: list[str]
    ai_copilot_prompt_block: str
    markdown_document: str
    sha256_hash: str


class AuditLogEntry(BaseModel):
    """Single immutable row from the SQLite audit_log table."""

    id: int
    timestamp_utc: str
    actor: str
    action: str
    target_dag_id: str | None = None
    request_id: str
    outcome: str
    payload_hash: str
    metadata: dict[str, Any] = Field(default_factory=dict)


class AuditLogResponse(BaseModel):
    """Response model for GET /api/v1/audit."""

    total_count: int
    returned_count: int
    entries: list[AuditLogEntry]


class HealthResponse(BaseModel):
    """Response model for GET /health."""

    status: Literal["ok", "degraded"]
    service: str
    version: str
    organization: str
    mock_mode: bool
    read_only_enforced: bool
    sqlite_audit_status: Literal["ok", "error"]
    audit_row_count: int
    monitored_dag_count: int
