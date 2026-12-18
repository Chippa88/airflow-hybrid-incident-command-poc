# Hybrid Apache Airflow + Mainframe Incident-Command POC

> **Strictly Read-Only Batch Observability, Automated Evidence Capture, AI-Ready Incident Briefs, and Immutable SQLite Audit Logging** — built with 100% synthetic data for fictional company **Northstar Retail & Logistics**.

![Northstar Hybrid Airflow Incident Command UI](screens/incident-command-ui.png)

## Why This Exists (Architecture Summary)

Enterprise retail and logistics batch platforms rarely live in one world: nightly **z/OS mainframe JES/JCL jobs** produce flat files or MQ events that trigger **Apache Airflow** DAGs feeding distribution centers, financial close, carrier dispatch, and BI marts. When a 4:00 AM batch misses SLA, on-call commanders waste critical minutes correlating JES return codes (e.g., `ABEND S0C7`, `RC=0012`) with Airflow sensor timeouts and schema contract failures — while needing ironclad guarantees that triage tooling **cannot accidentally mutate production Airflow state**.

This proof-of-concept demonstrates a clean, containerized, strictly read-only incident-command layer:

- **Zero-Mutation Read-Only Guardrails:** Every Airflow client call is gated by `assert_read_only()` (HTTP `GET` only; blocks `POST`/`PUT`/`PATCH`/`DELETE` and mutating paths like `/trigger`, `/clearTaskInstances`, `/pause`, `/unpause` with `ReadOnlyViolationError` -> HTTP `403`).
- **Hybrid Mainframe-to-Airflow Lineage:** Correlates z/OS LPAR, JES job ID, JCL proc, dataset/SFTP/MQ landing artifact, Airflow sensor/DAG tasks, and downstream business consumer impact in a single 5-stage lineage view.
- **1-Click Automated Evidence Capture:** Generates a SHA-256-hashed JSON + Markdown evidence bundle strictly via read-only `GET` telemetry.
- **AI-Ready Incident Brief Generator:** Emits structured JSON + Markdown incident briefs (severity, blast radius, mainframe context, failing task logs, UTC timeline, read-only triage steps, and an LLM copilot prompt context block).
- **Append-Only SQLite Audit Trail:** Every inspection, lineage query, evidence capture, incident brief generation, and blocked mutation attempt is persisted to SQLite with database-level `BEFORE UPDATE` / `BEFORE DELETE` immutability triggers.
- **100% Local Mock Mode:** Runs end-to-end with zero live Airflow instance and zero production credentials via a deterministic seeded synthetic simulator (`SIMULATOR_SEED=20261218`).

---

## Architecture Diagram

```text
+------------------------------------------------------------------------------+
|                  STREAMLIT INCIDENT-COMMAND UI  (:8501)                      |
|  - Live DAG Health KPIs & Filterable Table                                   |
|  - 5-Stage Hybrid Mainframe -> Airflow Lineage Viewer                        |
|  - 1-Click Evidence Capture (JSON/MD) & AI-Ready Incident Brief Generator    |
|  - Append-Only SQLite Audit-Trail Explorer                                   |
+-------------------------------------+----------------------------------------+
                                      | HTTP (JSON)
                                      v
+------------------------------------------------------------------------------+
|                FASTAPI READ-ONLY REST BACKEND  (:8000)                       |
|  [Edge Guardrail Middleware: blocks PUT/PATCH/DELETE & non-allowlisted POST] |
|                                                                              |
|  GET  /health                        GET  /api/v1/lineage/hybrid[/{dag_id}]  |
|  GET  /api/v1/dags                   POST /api/v1/evidence/capture  (RO*)    |
|  GET  /api/v1/dags/{dag_id}/runs     POST /api/v1/incidents/brief   (RO*)    |
|  GET  /api/v1/audit                                                          |
+-------------------+--------------------------------------+-------------------+
                    | (Airflow GET-only adapter)           | (Append-only)
                    v                                      v
+----------------------------------------+   +---------------------------------+
|  STRICT READ-ONLY AIRFLOW ADAPTER      |   |  SQLITE AUDIT TRAIL (data/)     |
|  assert_read_only("GET", path)         |   |  - WAL mode                     |
|  Blocks trigger/clear/pause/delete     |   |  - SHA-256 payload_hash         |
|  with ReadOnlyViolationError (403)     |   |  - SQL triggers block UPDATE &  |
|                                        |   |    DELETE (provably immutable)  |
|  [MOCK_MODE=true]                      |   +---------------------------------+
|  SyntheticAirflowSimulator (Seeded)    |
|  z/OS JES/JCL -> SFTP/MQ -> Airflow    |
+----------------------------------------+
  * RO = Read-only against Airflow (GET telemetry only; generates local artifact)
```

---

## Evidence Capture & AI-Ready Incident Brief Preview

![Evidence Capture and Incident Brief UI](screens/evidence-incident-brief.png)

---

## Quickstart: Docker Compose (Mock Mode)

```bash
docker compose up --build
```

- **FastAPI Backend + OpenAPI Docs:** `http://127.0.0.1:8000/docs`
- **Streamlit Incident-Command UI:** `http://127.0.0.1:8501`
- **Persistent SQLite Audit Volume:** mounted at `/app/data/audit.db` inside the `api` container.

---

## Quickstart: Local Mock Mode (Python 3.11+)

```bash
# 1. Create virtual environment & install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Run automated pytest suite
pytest -v

# 3. Terminal 1 — Start FastAPI Read-Only Backend (Mock Mode)
MOCK_MODE=true AUDIT_DB_PATH=data/audit.db uvicorn app.api:app --host 127.0.0.1 --port 8000

# 4. Terminal 2 — Start Streamlit Incident-Command UI
API_BASE_URL=http://127.0.0.1:8000 MOCK_MODE=true streamlit run app/ui.py --server.port 8501
```

---

## Read-Only Security Model

Defense-in-depth ensures this console can **never** mutate Airflow state:

1. **Client-Adapter Enforcement (`app/airflow_client.py`):** `assert_read_only(method, path)` allows only HTTP `GET` and rejects any mutating path pattern (`/trigger`, `/clearTaskInstances`, `/clear`, `/pause`, `/unpause`, `/set_state`, `/delete`), raising `ReadOnlyViolationError`.
2. **API-Edge Guardrail Middleware (`app/api.py`):** Rejects `PUT`, `PATCH`, `DELETE`, and any `POST` outside the two local artifact generators (`/api/v1/evidence/capture`, `/api/v1/incidents/brief`) with HTTP `403 Forbidden`.
3. **Immutable Audit Trail (`app/audit.py`):** Every allowed inspection, artifact generation, and blocked mutation attempt is written to SQLite with a SHA-256 `payload_hash`. Database triggers abort any `UPDATE` or `DELETE` on `audit_log`.

---

## Synthetic Scenarios Included (Northstar Retail & Logistics)

| DAG ID | Domain | Mainframe JES Job | Scenario |
| :--- | :--- | :--- | :--- |
| `ns_supply_chain_replenishment_dag` | `supply_chain` | `NSPR010J` (`ABEND S0C7`) | Truncated flat file -> schema row-count contract failure + SLA miss (SEV-1) |
| `ns_finance_gl_close_dag` | `finance_close` | `NSFN040J` (`RC=0004`) | Delayed MQ event (+47 min) -> subledger reconciliation `up_for_retry` + SLA miss |
| `ns_logistics_carrier_dispatch_dag` | `logistics_dispatch` | `NSLG030J` (`RC=0012`) | SFTP gateway reset -> missing landing file -> Airflow sensor timeout (SEV-1) |
| `ns_store_inventory_snapshot_dag` | `store_inventory` | `NSIV020J` (`RC=0000`) | Healthy end-to-end run within SLA |
| `ns_bi_executive_mart_refresh_dag` | `bi_marts` | `NSBI090J` (`RC=0000`) | Healthy end-to-end run within SLA |
| `ns_dc_dock_scheduling_dag` | `supply_chain` | `NSDC055J` (`RC=0000`) | Healthy end-to-end run within SLA |

---

## Project Structure

```text
airflow-hybrid-incident-command-poc/
├── app/
│   ├── airflow_client.py   # Strict GET-only Airflow adapter + ReadOnlyViolationError
│   ├── api.py              # FastAPI read-only REST API + edge guardrail middleware
│   ├── audit.py            # Append-only SQLite audit log with immutability triggers
│   ├── config.py           # Environment-driven runtime configuration
│   ├── evidence.py         # Automated evidence bundle builder (JSON + Markdown)
│   ├── incident_brief.py   # Structured AI-ready incident brief generator
│   ├── models.py           # Pydantic v2 domain and response schemas
│   ├── simulator.py        # Deterministic seeded Northstar hybrid batch simulator
│   └── ui.py               # Streamlit Incident-Command Dashboard UI
├── data/                   # Runtime SQLite audit DB mount point (*.db gitignored)
├── screens/                # Verified desktop screenshots of Streamlit UI
├── tests/                  # Automated pytest suite (34 tests)
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
├── requirements.txt
└── README.md
```
