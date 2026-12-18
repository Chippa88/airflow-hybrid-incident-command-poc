"""Streamlit Incident-Command Dashboard UI consuming the FastAPI Read-Only Backend."""

from __future__ import annotations

import json
import os
from typing import Any

import httpx
import pandas as pd
import streamlit as st

API_BASE_URL = os.getenv("API_BASE_URL", "http://127.0.0.1:8000").rstrip("/")

st.set_page_config(
    page_title="Northstar Hybrid Airflow Incident Command",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Clean light-mode executive control-room styling (sharp contrast, zero clutter)
st.markdown(
    """
    <style>
    .stApp {
        background-color: #f8fafc;
        color: #0f172a;
    }
    .block-container {
        padding-top: 1.5rem;
        padding-bottom: 2rem;
        max-width: 1360px;
    }
    .header-bar {
        display: flex;
        justify-content: space-between;
        align-items: center;
        background: #ffffff;
        border: 1px solid #e2e8f0;
        border-radius: 10px;
        padding: 16px 20px;
        margin-bottom: 18px;
    }
    .header-title {
        font-size: 1.35rem;
        font-weight: 700;
        color: #0f172a;
        margin: 0;
    }
    .header-sub {
        font-size: 0.85rem;
        color: #475569;
        margin-top: 2px;
    }
    .pill {
        display: inline-block;
        padding: 4px 10px;
        border-radius: 999px;
        font-size: 0.75rem;
        font-weight: 600;
        margin-left: 6px;
        border: 1px solid transparent;
    }
    .pill-ro { background: #ecfdf5; color: #065f46; border-color: #a7f3d0; }
    .pill-mock { background: #eff6ff; color: #1e40af; border-color: #bfdbfe; }
    .pill-audit { background: #f1f5f9; color: #334155; border-color: #cbd5e1; }
    .lineage-card {
        background: #ffffff;
        border: 1px solid #e2e8f0;
        border-radius: 8px;
        padding: 12px 14px;
        margin-bottom: 10px;
    }
    .stage-box {
        background: #f8fafc;
        border: 1px solid #cbd5e1;
        border-radius: 6px;
        padding: 10px;
        min-height: 92px;
    }
    .stage-critical { border-left: 4px solid #dc2626; background: #fef2f2; }
    .stage-degraded { border-left: 4px solid #d97706; background: #fffbeb; }
    .stage-healthy { border-left: 4px solid #16a34a; background: #f0fdf4; }
    .badge {
        display: inline-block;
        padding: 2px 8px;
        border-radius: 4px;
        font-size: 0.72rem;
        font-weight: 700;
        text-transform: uppercase;
    }
    .b-crit { background: #fee2e2; color: #991b1b; }
    .b-warn { background: #fef3c7; color: #92400e; }
    .b-ok { background: #dcfce7; color: #166534; }
    </style>
    """,
    unsafe_allow_html=True,
)


def api_get(path: str, params: dict[str, Any] | None = None, actor: str = "ui-commander") -> dict[str, Any]:
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(
            f"{API_BASE_URL}{path}",
            params=params,
            headers={"X-Actor": actor},
        )
        resp.raise_for_status()
        return resp.json()


def api_post(path: str, payload: dict[str, Any], actor: str = "ui-commander") -> dict[str, Any]:
    with httpx.Client(timeout=15.0) as client:
        resp = client.post(
            f"{API_BASE_URL}{path}",
            json=payload,
            headers={"X-Actor": actor},
        )
        resp.raise_for_status()
        return resp.json()


try:
    health = api_get("/health")
    dag_payload = api_get("/api/v1/dags")
    lineage_payload = api_get("/api/v1/lineage/hybrid")
except Exception as exc:
    st.error(
        f"Unable to reach FastAPI Read-Only Backend at {API_BASE_URL}. "
        f"Start it with: uvicorn app.api:app --host 127.0.0.1 --port 8000 ({exc})"
    )
    st.stop()

mode_label = "MOCK MODE" if health.get("mock_mode") else "LIVE READ-ONLY"
audit_label = f"SQLITE AUDIT: {health.get('sqlite_audit_status', 'unknown').upper()} ({health.get('audit_row_count', 0)} rows)"

st.markdown(
    f"""
    <div class="header-bar">
        <div>
            <div class="header-title">Northstar Retail &amp; Logistics — Hybrid Airflow Incident Command</div>
            <div class="header-sub">Read-Only Apache Airflow + z/OS Mainframe JES/JCL Batch Observability &amp; Evidence Console</div>
        </div>
        <div>
            <span class="pill pill-ro">READ-ONLY ENFORCED (GET ONLY)</span>
            <span class="pill pill-mock">{mode_label}</span>
            <span class="pill pill-audit">{audit_label}</span>
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

kpis = dag_payload["kpis"]
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Monitored Hybrid DAGs", kpis["total_dags"])
c2.metric("Failed DAGs", kpis["failed_dags"], delta="Action Needed" if kpis["failed_dags"] else "Clear", delta_color="inverse")
c3.metric("Retrying DAGs", kpis["retrying_dags"])
c4.metric("Mainframe Anomalies", kpis["mainframe_anomalies"])
c5.metric("Active SLA Misses", kpis["sla_misses"])

st.divider()

TAB_KEYS = {
    "health": "DAG Health & Runs",
    "lineage": "Hybrid Mainframe Lineage",
    "evidence": "Evidence Capture & Incident Brief",
    "audit": "SQLite Audit Trail",
}
qp_tab = st.query_params.get("tab", "health")
default_tab_label = TAB_KEYS.get(qp_tab, TAB_KEYS["health"])
active_tab = st.radio(
    "Command Console View",
    list(TAB_KEYS.values()),
    index=list(TAB_KEYS.values()).index(default_tab_label),
    horizontal=True,
    label_visibility="collapsed",
)

dags = dag_payload["dags"]
dag_ids = [d["dag_id"] for d in dags]
default_incident_idx = 0
for idx, d in enumerate(dags):
    if d["latest_state"] == "failed":
        default_incident_idx = idx
        break

if active_tab == TAB_KEYS["health"]:
    f1, f2, f3 = st.columns([2, 2, 2])
    domains = ["all"] + sorted({d["domain"] for d in dags})
    states = ["all", "failed", "up_for_retry", "success"]
    sel_domain = f1.selectbox("Business Domain", domains, index=0)
    sel_state = f2.selectbox("Latest DAG State", states, index=0)
    only_sla = f3.checkbox("SLA Misses Only", value=False)

    filtered = [
        d
        for d in dags
        if (sel_domain == "all" or d["domain"] == sel_domain)
        and (sel_state == "all" or d["latest_state"] == sel_state)
        and (not only_sla or d["latest_sla_missed"])
    ]

    table_rows = [
        {
            "DAG ID": d["dag_id"],
            "Domain": d["domain"],
            "Criticality": d["criticality"].upper(),
            "Latest State": d["latest_state"].upper(),
            "Mainframe JES": d["mainframe_job"],
            "z/OS RC": d["mainframe_return_code"],
            "Trigger Status": d["mainframe_trigger_status"].upper(),
            "SLA Missed": "YES" if d["latest_sla_missed"] else "NO",
            "Failed Tasks": d["failed_task_count"],
            "Business Consumer": d["business_consumer"],
        }
        for d in filtered
    ]
    st.dataframe(pd.DataFrame(table_rows), use_container_width=True, hide_index=True)

    st.subheader("Inspect Latest Run & Task Logs (Read-Only)")
    inspect_dag = st.selectbox("Select DAG to inspect", dag_ids, index=default_incident_idx, key="inspect_dag")
    runs_data = api_get(f"/api/v1/dags/{inspect_dag}/runs")
    latest_run = runs_data["runs"][0]
    mf = latest_run["mainframe_trigger"]

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Latest Run State", latest_run["state"].upper())
    m2.metric("JES Job / LPAR", f"{mf['jes_job_name']} ({mf['lpar']})")
    m3.metric("Return Code", mf["return_code"])
    m4.metric("Rows Landed", f"{mf['record_count']:,} / {mf['expected_min_records']:,}")

    st.info(f"**Mainframe Diagnostic ({mf['jes_job_id']}):** {mf['diagnostic_note']}")

    task_df = pd.DataFrame(
        [
            {
                "Task ID": t["task_id"],
                "Operator": t["operator"],
                "State": t["state"].upper(),
                "Try": f"{t['try_number']}/{t['max_tries']}",
                "Duration (s)": t["duration_seconds"] if t["duration_seconds"] is not None else "-",
                "Log Excerpt": t["log_excerpt"].splitlines()[0] if t["log_excerpt"] else "",
            }
            for t in latest_run["tasks"]
        ]
    )
    st.dataframe(task_df, use_container_width=True, hide_index=True)

elif active_tab == TAB_KEYS["lineage"]:
    st.subheader("End-to-End Hybrid Mainframe -> Landing -> Airflow -> Business Consumer Lineage")
    for rec in lineage_payload["lineages"]:
        health_tag = rec["overall_health"]
        badge_cls = "b-crit" if health_tag == "critical" else ("b-warn" if health_tag == "degraded" else "b-ok")
        bottleneck_html = ""
        if rec.get("bottleneck_summary"):
            bottleneck_html = (
                f'<div style="color:#991b1b;font-size:0.86rem;margin-bottom:8px;">'
                f'<strong>Bottleneck ({rec["bottleneck_stage"]}):</strong> {rec["bottleneck_summary"]}</div>'
            )
        st.markdown(
            f"""
            <div class="lineage-card">
                <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
                    <div><strong>{rec['dag_id']}</strong> <span style="color:#64748b;font-size:0.85rem;">({rec['domain']} | {rec['run_id']})</span></div>
                    <span class="badge {badge_cls}">{health_tag}</span>
                </div>
                {bottleneck_html}
            </div>
            """,
            unsafe_allow_html=True,
        )
        cols = st.columns(len(rec["nodes"]))
        for col, node in zip(cols, rec["nodes"]):
            st_val = str(node["status"]).lower()
            if st_val in {"abend", "missing", "failed", "truncated", "impacted_stale"}:
                cls = "stage-critical"
            elif st_val in {"delayed", "up_for_retry", "sla_at_risk"}:
                cls = "stage-degraded"
            else:
                cls = "stage-healthy"
            col.markdown(
                f"""
                <div class="stage-box {cls}">
                    <div style="font-size:0.70rem;text-transform:uppercase;color:#475569;font-weight:700;">{node['stage'].replace('_', ' ')}</div>
                    <div style="font-size:0.84rem;font-weight:600;margin-top:4px;color:#0f172a;">{node['label']}</div>
                    <div style="font-size:0.76rem;margin-top:6px;color:#334155;">Status: <strong>{node['status'].upper()}</strong></div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        st.write("")

elif active_tab == TAB_KEYS["evidence"]:
    st.subheader("1-Click Read-Only Evidence Capture & AI-Ready Incident Brief")
    col_sel, col_actor = st.columns([3, 2])
    target_dag = col_sel.selectbox("Target DAG", dag_ids, index=default_incident_idx, key="ev_dag")
    actor_name = col_actor.text_input("Incident Commander Actor ID", value="oncall-commander")

    b1, b2 = st.columns(2)
    capture_clicked = b1.button("Capture Read-Only Evidence Bundle", type="primary", use_container_width=True)
    brief_clicked = b2.button("Generate AI-Ready Incident Brief", use_container_width=True)

    if capture_clicked:
        st.session_state["last_evidence"] = api_post(
            "/api/v1/evidence/capture",
            {"dag_id": target_dag, "actor": actor_name, "include_logs": True},
            actor=actor_name,
        )
    if brief_clicked:
        st.session_state["last_brief"] = api_post(
            "/api/v1/incidents/brief",
            {"dag_id": target_dag, "actor": actor_name},
            actor=actor_name,
        )

    if "last_evidence" not in st.session_state:
        st.session_state["last_evidence"] = api_post(
            "/api/v1/evidence/capture",
            {"dag_id": target_dag, "actor": actor_name, "include_logs": True},
            actor=actor_name,
        )
    if "last_brief" not in st.session_state:
        st.session_state["last_brief"] = api_post(
            "/api/v1/incidents/brief",
            {"dag_id": target_dag, "actor": actor_name},
            actor=actor_name,
        )

    left_col, right_col = st.columns(2)
    with left_col:
        ev = st.session_state["last_evidence"]
        st.markdown(f"#### Evidence Bundle `{ev['bundle_id']}`")
        st.caption(f"SHA-256: `{ev['sha256_hash']}` | Read-Only Verified: `{ev['read_only_verified']}`")
        d1, d2 = st.columns(2)
        d1.download_button(
            "Download Evidence JSON",
            data=json.dumps(ev, indent=2),
            file_name=f"{ev['bundle_id']}_{ev['dag_id']}.json",
            mime="application/json",
            use_container_width=True,
        )
        d2.download_button(
            "Download Evidence Markdown",
            data=ev["markdown_report"],
            file_name=f"{ev['bundle_id']}_{ev['dag_id']}.md",
            mime="text/markdown",
            use_container_width=True,
        )
        with st.expander("Rendered Evidence Markdown", expanded=True):
            st.markdown(ev["markdown_report"])

    with right_col:
        br = st.session_state["last_brief"]
        st.markdown(f"#### Incident Brief `{br['brief_id']}` ({br['severity']})")
        st.caption(f"SHA-256: `{br['sha256_hash']}`")
        st.download_button(
            "Download Incident Brief Markdown",
            data=br["markdown_document"],
            file_name=f"{br['brief_id']}_{br['dag_id']}.md",
            mime="text/markdown",
            use_container_width=True,
        )
        with st.expander("AI-Ready Incident Documentation Preview", expanded=True):
            st.markdown(br["markdown_document"])

elif active_tab == TAB_KEYS["audit"]:
    st.subheader("Immutable SQLite Audit Trail Explorer")
    af1, af2 = st.columns([2, 2])
    action_filter = af1.selectbox(
        "Filter by Action",
        ["all", "list_dags", "list_dag_runs", "get_hybrid_lineage", "capture_evidence", "generate_incident_brief", "blocked_mutation_attempt"],
    )
    outcome_filter = af2.selectbox("Filter by Outcome", ["all", "allowed", "blocked_read_only", "not_found"])

    audit_params: dict[str, Any] = {"limit": 100}
    if action_filter != "all":
        audit_params["action"] = action_filter
    if outcome_filter != "all":
        audit_params["outcome"] = outcome_filter

    audit_resp = api_get("/api/v1/audit", params=audit_params)
    st.caption(f"Total matching immutable SQLite audit rows: **{audit_resp['total_count']}** (showing latest {audit_resp['returned_count']})")

    audit_rows = [
        {
            "ID": e["id"],
            "Timestamp (UTC)": e["timestamp_utc"],
            "Actor": e["actor"],
            "Action": e["action"],
            "Target DAG": e["target_dag_id"] or "-",
            "Outcome": e["outcome"].upper(),
            "Request ID": e["request_id"],
            "Payload SHA-256": e["payload_hash"][:16] + "...",
        }
        for e in audit_resp["entries"]
    ]
    st.dataframe(pd.DataFrame(audit_rows), use_container_width=True, hide_index=True)
