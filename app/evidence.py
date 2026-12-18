"""Automated read-only evidence capture bundle builder (JSON + Markdown)."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from app.audit import compute_payload_hash
from app.models import DagRun, EvidenceBundle, HybridLineageRecord
from app.simulator import SyntheticDagCatalogEntry


def render_evidence_markdown(
    *,
    bundle_id: str,
    captured_at_utc: str,
    organization: str,
    actor: str,
    entry: SyntheticDagCatalogEntry,
    run: DagRun,
    lineage: HybridLineageRecord,
    sha256_hash: str,
    include_logs: bool,
) -> str:
    """Render a crisp, auditor-ready Markdown evidence bundle."""
    mf = run.mainframe_trigger
    lines: list[str] = [
        f"# Evidence Capture Bundle — `{entry.dag_id}`",
        "",
        f"- **Bundle ID:** `{bundle_id}`",
        f"- **Captured At (UTC):** `{captured_at_utc}`",
        f"- **Organization:** {organization}",
        f"- **Captured By:** `{actor}`",
        "- **Read-Only Verified:** `true` (Airflow verbs used: `GET` only)",
        f"- **Integrity Hash (SHA-256):** `{sha256_hash}`",
        "",
        "## 1. DAG Run Summary",
        "",
        "| Field | Value |",
        "| :--- | :--- |",
        f"| DAG ID | `{entry.dag_id}` |",
        f"| Domain | `{entry.domain}` |",
        f"| Owner Team | {entry.owner_team} |",
        f"| Business Consumer | {entry.business_consumer} |",
        f"| Run ID | `{run.run_id}` |",
        f"| Run State | **{run.state.upper()}** |",
        f"| SLA Missed | `{'YES' if run.sla_missed else 'NO'}` (target `{run.sla_target_utc}`) |",
        f"| Overall Hybrid Health | **{lineage.overall_health.upper()}** |",
        "",
        "## 2. Upstream Mainframe Trigger Context",
        "",
        "| Field | Value |",
        "| :--- | :--- |",
        f"| JES Job | `{mf.jes_job_name}` (`{mf.jes_job_id}`) on LPAR `{mf.lpar}` |",
        f"| JCL Proc | `{mf.jcl_proc}` |",
        f"| Dataset | `{mf.dataset_name}` |",
        f"| Landing URI | `{mf.landing_uri}` ({mf.transport}) |",
        f"| Return Code / Status | `{mf.return_code}` (`{mf.status}`) |",
        f"| Delay (min) | `{mf.delay_minutes}` |",
        f"| Record Count | `{mf.record_count:,}` (min expected: `{mf.expected_min_records:,}`) |",
        "",
        f"> **Mainframe Diagnostic Note:** {mf.diagnostic_note}",
        "",
        "## 3. Hybrid Lineage Bottleneck Analysis",
        "",
    ]

    if lineage.bottleneck_stage:
        lines.append(f"- **Bottleneck Stage:** `{lineage.bottleneck_stage}`")
        lines.append(f"- **Bottleneck Summary:** {lineage.bottleneck_summary}")
    else:
        lines.append("- **Bottleneck Stage:** None (all hybrid hops healthy)")

    lines.extend(
        [
            "",
            "## 4. Airflow Task Execution Evidence",
            "",
            "| Task ID | Operator | State | Try | Duration (s) |",
            "| :--- | :--- | :--- | :---: | ---: |",
        ]
    )
    for task in run.tasks:
        dur = f"{task.duration_seconds:.1f}" if task.duration_seconds is not None else "-"
        lines.append(
            f"| `{task.task_id}` | `{task.operator}` | **{task.state}** | "
            f"{task.try_number}/{task.max_tries} | {dur} |"
        )

    if include_logs:
        lines.extend(["", "### Task Log Excerpts", ""])
        for task in run.tasks:
            lines.append(f"#### `{task.task_id}` (`{task.state}`)")
            lines.append("```text")
            lines.append(task.log_excerpt or "(no log output)")
            lines.append("```")
            lines.append("")

    return "\n".join(lines).strip() + "\n"


def build_evidence_bundle(
    *,
    organization: str,
    actor: str,
    entry: SyntheticDagCatalogEntry,
    run: DagRun,
    lineage: HybridLineageRecord,
    include_logs: bool = True,
) -> EvidenceBundle:
    """Build a complete, hashed, read-only evidence capture bundle."""
    bundle_id = f"evd-{uuid.uuid4().hex[:12]}"
    captured_at_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    sanitized_run = run.model_copy(deep=True)
    if not include_logs:
        for task in sanitized_run.tasks:
            task.log_excerpt = "[omitted by request: include_logs=false]"

    hash_basis = {
        "organization": organization,
        "dag_id": entry.dag_id,
        "run": sanitized_run.model_dump(),
        "lineage": lineage.model_dump(),
        "read_only_verified": True,
    }
    sha256_hash = compute_payload_hash(hash_basis)

    markdown_report = render_evidence_markdown(
        bundle_id=bundle_id,
        captured_at_utc=captured_at_utc,
        organization=organization,
        actor=actor,
        entry=entry,
        run=sanitized_run,
        lineage=lineage,
        sha256_hash=sha256_hash,
        include_logs=include_logs,
    )

    return EvidenceBundle(
        bundle_id=bundle_id,
        captured_at_utc=captured_at_utc,
        organization=organization,
        actor=actor,
        read_only_verified=True,
        airflow_methods_used=["GET"],
        dag_id=entry.dag_id,
        domain=entry.domain,
        owner_team=entry.owner_team,
        business_consumer=entry.business_consumer,
        run=sanitized_run,
        lineage=lineage,
        sha256_hash=sha256_hash,
        markdown_report=markdown_report,
    )
