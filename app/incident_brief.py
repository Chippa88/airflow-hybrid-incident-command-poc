"""Structured AI-ready incident documentation template generator."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from app.audit import compute_payload_hash
from app.models import (
    DagRun,
    HybridLineageRecord,
    IncidentBriefResponse,
    SeverityLevel,
)
from app.simulator import SyntheticDagCatalogEntry


def classify_severity(
    entry: SyntheticDagCatalogEntry,
    run: DagRun,
    override: SeverityLevel | None = None,
) -> SeverityLevel:
    """Derive incident severity from DAG criticality, run state, and SLA impact."""
    if override is not None:
        return override
    if run.state == "failed" and entry.criticality == "tier_1":
        return "SEV-1"
    if run.state == "failed" or (run.sla_missed and entry.criticality == "tier_1"):
        return "SEV-2"
    if run.state in {"up_for_retry", "running"} and run.sla_missed:
        return "SEV-2"
    if run.state != "success":
        return "SEV-3"
    return "INFO"


def build_incident_brief(
    *,
    organization: str,
    entry: SyntheticDagCatalogEntry,
    run: DagRun,
    lineage: HybridLineageRecord,
    severity_override: SeverityLevel | None = None,
) -> IncidentBriefResponse:
    """Generate a structured, AI-ready incident brief in JSON + Markdown."""
    brief_id = f"inc-{uuid.uuid4().hex[:10]}"
    generated_at_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    severity = classify_severity(entry, run, override=severity_override)
    mf = run.mainframe_trigger

    failing_tasks = [
        {
            "task_id": t.task_id,
            "operator": t.operator,
            "state": t.state,
            "try_number": t.try_number,
            "max_tries": t.max_tries,
            "duration_seconds": t.duration_seconds,
            "log_excerpt": t.log_excerpt,
        }
        for t in run.tasks
        if t.state in {"failed", "up_for_retry", "upstream_failed"}
    ]

    title = (
        f"[{severity}] {entry.dag_id} — {run.state.upper()} "
        f"(Mainframe {mf.jes_job_name} {mf.return_code})"
    )

    if run.state == "success":
        executive_summary = (
            f"DAG `{entry.dag_id}` completed cleanly for run `{run.run_id}` with upstream "
            f"mainframe job `{mf.jes_job_name}` (`{mf.return_code}`). No customer or SLA impact."
        )
    else:
        executive_summary = (
            f"Hybrid batch pipeline `{entry.dag_id}` ({entry.domain}) is in state `{run.state}` "
            f"for run `{run.run_id}` with SLA missed=`{run.sla_missed}`. "
            f"Upstream z/OS job `{mf.jes_job_name}` ({mf.jes_job_id} on {mf.lpar}) reported "
            f"`{mf.return_code}` ({mf.status}), impacting `{entry.business_consumer}`."
        )

    blast_radius: dict[str, Any] = {
        "domain": entry.domain,
        "criticality": entry.criticality,
        "owner_team": entry.owner_team,
        "business_consumer": entry.business_consumer,
        "sla_missed": run.sla_missed,
        "sla_target_utc": run.sla_target_utc,
        "downstream_blocked_tasks": [
            t.task_id for t in run.tasks if t.state in {"upstream_failed", "queued"}
        ],
        "overall_hybrid_health": lineage.overall_health,
        "bottleneck_stage": lineage.bottleneck_stage,
    }

    mainframe_context: dict[str, Any] = {
        "jes_job_name": mf.jes_job_name,
        "jes_job_id": mf.jes_job_id,
        "jcl_proc": mf.jcl_proc,
        "lpar": mf.lpar,
        "dataset_name": mf.dataset_name,
        "landing_uri": mf.landing_uri,
        "transport": mf.transport,
        "return_code": mf.return_code,
        "status": mf.status,
        "delay_minutes": mf.delay_minutes,
        "record_count": mf.record_count,
        "expected_min_records": mf.expected_min_records,
        "diagnostic_note": mf.diagnostic_note,
    }

    timeline: list[dict[str, str]] = [
        {
            "timestamp_utc": mf.scheduled_utc,
            "event": f"Mainframe JES job {mf.jes_job_name} ({mf.jes_job_id}) scheduled on {mf.lpar}.",
        }
    ]
    if mf.completed_utc:
        timeline.append(
            {
                "timestamp_utc": mf.completed_utc,
                "event": (
                    f"Mainframe job finished with {mf.return_code} ({mf.status}); "
                    f"landed {mf.record_count:,} records at {mf.landing_uri}."
                ),
            }
        )
    else:
        timeline.append(
            {
                "timestamp_utc": run.start_utc,
                "event": f"Mainframe landing artifact missing ({mf.return_code}); Airflow run started waiting.",
            }
        )
    for task in run.tasks:
        if task.start_utc:
            timeline.append(
                {
                    "timestamp_utc": task.start_utc,
                    "event": f"Airflow task `{task.task_id}` entered `{task.state}` (try {task.try_number}/{task.max_tries}).",
                }
            )
    if run.end_utc:
        timeline.append(
            {
                "timestamp_utc": run.end_utc,
                "event": f"Airflow DAG run `{run.run_id}` reached terminal state `{run.state}`.",
            }
        )

    if mf.status == "abend":
        triage_steps = [
            f"[READ-ONLY] Pull full JES spool output (SYSPRINT/SYSOUT) for {mf.jes_job_name} ({mf.jes_job_id}) on {mf.lpar} to inspect the S0C7 offending input record.",
            f"[READ-ONLY] Verify landing object byte size and trailer record at {mf.landing_uri} without mutating Airflow state.",
            f"[ESCALATE] Engage Mainframe Batch Operations + {entry.owner_team} to remediate bad packed-decimal record and confirm clean re-extract before any authorized Airflow rerun.",
            f"[COMMS] Notify stakeholders for {entry.business_consumer} that prior-day snapshot remains active during recovery.",
        ]
    elif mf.status == "missing":
        triage_steps = [
            f"[READ-ONLY] Inspect managed SFTP gateway logs for JES job {mf.jes_job_name} ({mf.jes_job_id}) transfer step (RC=0012).",
            f"[READ-ONLY] Confirm source dataset {mf.dataset_name} exists and is cataloged on {mf.lpar}.",
            f"[ESCALATE] Request Mainframe Operations to re-transmit the intact dataset to {mf.landing_uri}; do NOT clear Airflow sensor until landing checksum is verified.",
            f"[COMMS] Advise {entry.business_consumer} to remain on fallback wave schedule until landing file arrives.",
        ]
    elif mf.status == "delayed" or run.state == "up_for_retry":
        active_task = failing_tasks[0]["task_id"] if failing_tasks else "active_task"
        triage_steps = [
            f"[READ-ONLY] Monitor automatic retry progression on task `{active_task}` via GET-only polling.",
            "[READ-ONLY] Check warehouse lock contention on target curated tables before escalating.",
            f"[COMMS] Send proactive SLA-at-risk advisory to {entry.business_consumer} with updated ETA.",
        ]
    else:
        triage_steps = [
            "[READ-ONLY] No remediation required; archive evidence bundle for routine compliance audit.",
        ]

    ai_prompt_block = (
        f"You are assisting the on-call Incident Commander at {organization}. "
        "All Airflow telemetry below was captured strictly READ-ONLY (GET only). "
        f"Summarize root cause, draft a 3-sentence stakeholder update for {entry.business_consumer}, "
        f"and propose a change-controlled recovery checklist for {entry.owner_team} "
        "without issuing any automated Airflow mutations.\n"
        f"Context: dag_id={entry.dag_id}, run_id={run.run_id}, state={run.state}, "
        f"severity={severity}, jes_job={mf.jes_job_name} ({mf.jes_job_id}), "
        f"rc={mf.return_code}, bottleneck={lineage.bottleneck_stage or 'none'}."
    )

    blocked_str = ", ".join(f"`{t}`" for t in blast_radius["downstream_blocked_tasks"]) or "None"
    md_lines = [
        f"# {title}",
        "",
        f"- **Brief ID:** `{brief_id}`",
        f"- **Generated (UTC):** `{generated_at_utc}`",
        f"- **Organization:** {organization}",
        f"- **Severity:** `{severity}`",
        "- **Read-Only Telemetry Guarantee:** Strictly `GET`-only against Airflow (no state mutated)",
        "",
        "## Executive Summary",
        "",
        executive_summary,
        "",
        "## Blast Radius & Business Impact",
        "",
        f"- **Domain:** `{entry.domain}` (`{entry.criticality}`)",
        f"- **Owner Team:** {entry.owner_team}",
        f"- **Impacted Consumer:** {entry.business_consumer}",
        f"- **SLA Missed:** `{'YES' if run.sla_missed else 'NO'}` (target `{run.sla_target_utc}`)",
        f"- **Bottleneck Stage:** `{lineage.bottleneck_stage or 'none'}`",
        f"- **Downstream Blocked Tasks:** {blocked_str}",
        "",
        "## Hybrid Mainframe Trigger Context",
        "",
        f"- **JES Job:** `{mf.jes_job_name}` (`{mf.jes_job_id}`) on LPAR `{mf.lpar}` via `{mf.jcl_proc}`",
        f"- **Dataset -> Landing:** `{mf.dataset_name}` -> `{mf.landing_uri}` (`{mf.transport}`)",
        f"- **Return Code / Status:** `{mf.return_code}` / `{mf.status}` (delay `{mf.delay_minutes}` min)",
        f"- **Record Volume:** `{mf.record_count:,}` (expected >= `{mf.expected_min_records:,}`)",
        f"- **Diagnostic Note:** {mf.diagnostic_note}",
        "",
        "## Failing / Retrying Task Signals",
        "",
    ]

    if failing_tasks:
        for ft in failing_tasks:
            md_lines.append(
                f"### `{ft['task_id']}` — `{ft['state']}` ({ft['operator']}, try {ft['try_number']}/{ft['max_tries']})"
            )
            md_lines.append("```text")
            md_lines.append(str(ft["log_excerpt"] or "(no log excerpt)"))
            md_lines.append("```")
            md_lines.append("")
    else:
        md_lines.append("No failing or retrying tasks observed in this run.")
        md_lines.append("")

    md_lines.append("## Chronological Timeline (UTC)")
    md_lines.append("")
    for item in timeline:
        md_lines.append(f"- `{item['timestamp_utc']}` — {item['event']}")

    md_lines.extend(["", "## Recommended Read-Only Triage Next Steps", ""])
    for idx, step in enumerate(triage_steps, start=1):
        md_lines.append(f"{idx}. {step}")

    md_lines.extend(
        [
            "",
            "## AI Copilot Prompt Context Block",
            "",
            "```text",
            ai_prompt_block,
            "```",
            "",
        ]
    )

    markdown_document = "\n".join(md_lines)
    sha256_hash = compute_payload_hash(
        {
            "dag_id": entry.dag_id,
            "run_id": run.run_id,
            "severity": severity,
            "blast_radius": blast_radius,
            "mainframe_trigger_context": mainframe_context,
            "failing_tasks": failing_tasks,
        }
    )

    return IncidentBriefResponse(
        brief_id=brief_id,
        generated_at_utc=generated_at_utc,
        organization=organization,
        dag_id=entry.dag_id,
        run_id=run.run_id,
        severity=severity,
        title=title,
        executive_summary=executive_summary,
        blast_radius=blast_radius,
        mainframe_trigger_context=mainframe_context,
        failing_tasks=failing_tasks,
        timeline=timeline,
        recommended_readonly_triage_steps=triage_steps,
        ai_copilot_prompt_block=ai_prompt_block,
        markdown_document=markdown_document,
        sha256_hash=sha256_hash,
    )
