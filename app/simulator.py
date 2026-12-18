"""Deterministic synthetic Airflow + z/OS Mainframe batch simulator.

100% synthetic data for fictional company "Northstar Retail & Logistics".
Zero proprietary data, zero real company names, zero live credentials.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Literal

from app.models import (
    DagRun,
    DagSummary,
    HybridLineageNode,
    HybridLineageRecord,
    MainframeTriggerEvent,
    TaskInstance,
)


@dataclass(frozen=True)
class SyntheticDagCatalogEntry:
    dag_id: str
    domain: str
    owner_team: str
    schedule: str
    description: str
    business_consumer: str
    criticality: Literal["tier_1", "tier_2", "tier_3"]
    jes_job_name: str
    jcl_proc: str
    lpar: str
    dataset_prefix: str
    landing_prefix: str
    transport: Literal["SFTP", "MQ_EVENT", "OBJECT_LANDING"]
    trigger_type: Literal["mainframe_file_sensor", "mainframe_mq_event", "scheduled_hybrid"]
    sensor_task_id: str


CATALOG: tuple[SyntheticDagCatalogEntry, ...] = (
    SyntheticDagCatalogEntry(
        dag_id="ns_supply_chain_replenishment_dag",
        domain="supply_chain",
        owner_team="Supply Chain Data Engineering",
        schedule="0 4 * * *",
        description="Ingests nightly mainframe DC replenishment extract and allocates store pallet orders.",
        business_consumer="Regional Distribution Center Replenishment Portal (42 DCs)",
        criticality="tier_1",
        jes_job_name="NSPR010J",
        jcl_proc="PROCLIB(NSREPLEN)",
        lpar="ZNS1",
        dataset_prefix="NS.PROD.REPLEN",
        landing_prefix="s3://northstar-landing-prod/supply-chain/replenishment",
        transport="SFTP",
        trigger_type="mainframe_file_sensor",
        sensor_task_id="wait_for_replenishment_extract",
    ),
    SyntheticDagCatalogEntry(
        dag_id="ns_finance_gl_close_dag",
        domain="finance_close",
        owner_team="Enterprise Finance Platform",
        schedule="30 3 * * *",
        description="Reconciles daily store POS subledger postings from z/OS batch GL extract.",
        business_consumer="Corporate Financial Close & Treasury Dashboard",
        criticality="tier_1",
        jes_job_name="NSFN040J",
        jcl_proc="PROCLIB(NSGLPOST)",
        lpar="ZNS1",
        dataset_prefix="NS.PROD.GLPOST",
        landing_prefix="s3://northstar-landing-prod/finance/gl-close",
        transport="MQ_EVENT",
        trigger_type="mainframe_mq_event",
        sensor_task_id="await_gl_mq_completion_event",
    ),
    SyntheticDagCatalogEntry(
        dag_id="ns_logistics_carrier_dispatch_dag",
        domain="logistics_dispatch",
        owner_team="Transportation & Fleet Analytics",
        schedule="15 4 * * *",
        description="Builds outbound carrier wave manifests from mainframe yard-management feed.",
        business_consumer="Northstar Carrier Dispatch & Yard Gate Control",
        criticality="tier_1",
        jes_job_name="NSLG030J",
        jcl_proc="PROCLIB(NSCARRIER)",
        lpar="ZNS2",
        dataset_prefix="NS.PROD.CARRIER",
        landing_prefix="s3://northstar-landing-prod/logistics/carrier-waves",
        transport="SFTP",
        trigger_type="mainframe_file_sensor",
        sensor_task_id="wait_for_carrier_manifest",
    ),
    SyntheticDagCatalogEntry(
        dag_id="ns_store_inventory_snapshot_dag",
        domain="store_inventory",
        owner_team="Merchandising & Inventory Engineering",
        schedule="0 3 * * *",
        description="Publishes nightly on-hand inventory snapshot across 640 Northstar retail stores.",
        business_consumer="Store Operations & Omnichannel Availability API",
        criticality="tier_2",
        jes_job_name="NSIV020J",
        jcl_proc="PROCLIB(NSINVSNP)",
        lpar="ZNS1",
        dataset_prefix="NS.PROD.INVSNAP",
        landing_prefix="s3://northstar-landing-prod/inventory/store-snapshot",
        transport="OBJECT_LANDING",
        trigger_type="mainframe_file_sensor",
        sensor_task_id="wait_for_inventory_snapshot_file",
    ),
    SyntheticDagCatalogEntry(
        dag_id="ns_bi_executive_mart_refresh_dag",
        domain="bi_marts",
        owner_team="Enterprise BI & Analytics",
        schedule="0 5 * * *",
        description="Refreshes curated executive KPI marts after upstream inventory and sales loads.",
        business_consumer="Executive Operations Scorecard & Weekly Board Packet",
        criticality="tier_2",
        jes_job_name="NSBI090J",
        jcl_proc="PROCLIB(NSBIFEED)",
        lpar="ZNS2",
        dataset_prefix="NS.PROD.BIFEED",
        landing_prefix="s3://northstar-landing-prod/bi/executive-marts",
        transport="MQ_EVENT",
        trigger_type="scheduled_hybrid",
        sensor_task_id="verify_bi_trigger_watermark",
    ),
    SyntheticDagCatalogEntry(
        dag_id="ns_dc_dock_scheduling_dag",
        domain="supply_chain",
        owner_team="Supply Chain Data Engineering",
        schedule="45 2 * * *",
        description="Synchronizes inbound vendor appointment slots from mainframe WMS batch.",
        business_consumer="Inbound Receiving & Dock Scheduling Console",
        criticality="tier_3",
        jes_job_name="NSDC055J",
        jcl_proc="PROCLIB(NSDOCKSC)",
        lpar="ZNS2",
        dataset_prefix="NS.PROD.DOCKSCH",
        landing_prefix="s3://northstar-landing-prod/supply-chain/dock-schedule",
        transport="SFTP",
        trigger_type="mainframe_file_sensor",
        sensor_task_id="wait_for_dock_schedule_extract",
    ),
)


class SyntheticAirflowSimulator:
    """Generates a deterministic, rich hybrid mainframe + Airflow dataset."""

    def __init__(self, seed: int = 20261218) -> None:
        self.seed = seed
        self._rng = random.Random(seed)
        self._catalog: dict[str, SyntheticDagCatalogEntry] = {c.dag_id: c for c in CATALOG}
        self._runs_by_dag: dict[str, list[DagRun]] = {}
        self._build_dataset()

    def _job_id(self, prefix_num: int) -> str:
        return f"JOB{prefix_num:05d}"

    def _build_healthy_run(
        self,
        entry: SyntheticDagCatalogEntry,
        date_tag: str,
        iso_date: str,
        job_num: int,
        expected_records: int,
    ) -> DagRun:
        rec_jitter = self._rng.randint(-120, 380)
        rec_count = max(expected_records + rec_jitter, expected_records)
        trigger = MainframeTriggerEvent(
            jes_job_name=entry.jes_job_name,
            jes_job_id=self._job_id(job_num),
            jcl_proc=entry.jcl_proc,
            lpar=entry.lpar,
            dataset_name=f"{entry.dataset_prefix}.D{date_tag}",
            landing_uri=f"{entry.landing_prefix}/dt={iso_date}/part-000.dat",
            transport=entry.transport,
            scheduled_utc=f"{iso_date}T03:00:00Z",
            completed_utc=f"{iso_date}T03:18:22Z",
            return_code="RC=0000",
            status="delivered",
            delay_minutes=0,
            record_count=rec_count,
            expected_min_records=expected_records,
            diagnostic_note="Batch completed cleanly on z/OS; checksum and record count verified.",
        )
        tasks = [
            TaskInstance(
                task_id=entry.sensor_task_id,
                operator="S3KeySensor" if entry.transport != "MQ_EVENT" else "MqEventSensor",
                state="success",
                try_number=1,
                max_tries=3,
                start_utc=f"{iso_date}T03:19:00Z",
                end_utc=f"{iso_date}T03:19:42Z",
                duration_seconds=42.0,
                upstream_task_ids=[],
                log_excerpt=(
                    f"[INFO] Detected trigger artifact {trigger.landing_uri} "
                    f"(JES={trigger.jes_job_id}, {trigger.return_code}, rows={rec_count})."
                ),
            ),
            TaskInstance(
                task_id="validate_staging_schema",
                operator="PythonOperator",
                state="success",
                try_number=1,
                max_tries=3,
                start_utc=f"{iso_date}T03:19:45Z",
                end_utc=f"{iso_date}T03:22:10Z",
                duration_seconds=145.0,
                upstream_task_ids=[entry.sensor_task_id],
                log_excerpt=f"[INFO] Schema contract v2.4 passed. Validated {rec_count} records, 0 null keys.",
            ),
            TaskInstance(
                task_id="transform_curated_tables",
                operator="SqlTransformOperator",
                state="success",
                try_number=1,
                max_tries=3,
                start_utc=f"{iso_date}T03:22:15Z",
                end_utc=f"{iso_date}T03:31:05Z",
                duration_seconds=530.0,
                upstream_task_ids=["validate_staging_schema"],
                log_excerpt="[INFO] Curated warehouse merge committed cleanly; partition stats refreshed.",
            ),
            TaskInstance(
                task_id="publish_business_dataset",
                operator="PublishDatasetOperator",
                state="success",
                try_number=1,
                max_tries=2,
                start_utc=f"{iso_date}T03:31:10Z",
                end_utc=f"{iso_date}T03:33:00Z",
                duration_seconds=110.0,
                upstream_task_ids=["transform_curated_tables"],
                log_excerpt=f"[INFO] Published curated view to {entry.business_consumer}. SLA met.",
            ),
        ]
        return DagRun(
            run_id=f"scheduled__{iso_date}T03:00:00+00:00",
            dag_id=entry.dag_id,
            logical_date_utc=f"{iso_date}T03:00:00Z",
            start_utc=f"{iso_date}T03:19:00Z",
            end_utc=f"{iso_date}T03:33:00Z",
            state="success",
            sla_missed=False,
            sla_target_utc=f"{iso_date}T04:30:00Z",
            trigger_type=entry.trigger_type,
            mainframe_trigger=trigger,
            tasks=tasks,
        )

    def _build_dataset(self) -> None:
        base_records = {
            "ns_supply_chain_replenishment_dag": 184000,
            "ns_finance_gl_close_dag": 96500,
            "ns_logistics_carrier_dispatch_dag": 41200,
            "ns_store_inventory_snapshot_dag": 512000,
            "ns_bi_executive_mart_refresh_dag": 78000,
            "ns_dc_dock_scheduling_dag": 19400,
        }

        for idx, entry in enumerate(CATALOG):
            exp = base_records[entry.dag_id]
            run_d16 = self._build_healthy_run(entry, "261216", "2026-12-16", 41000 + idx * 10, exp)
            run_d17 = self._build_healthy_run(entry, "261217", "2026-12-17", 42000 + idx * 10, exp)

            if entry.dag_id == "ns_supply_chain_replenishment_dag":
                run_d18 = self._build_supply_chain_abend_run(entry, exp)
            elif entry.dag_id == "ns_finance_gl_close_dag":
                run_d18 = self._build_finance_retry_run(entry, exp)
            elif entry.dag_id == "ns_logistics_carrier_dispatch_dag":
                run_d18 = self._build_logistics_missing_trigger_run(entry, exp)
            else:
                run_d18 = self._build_healthy_run(entry, "261218", "2026-12-18", 43000 + idx * 10, exp)

            self._runs_by_dag[entry.dag_id] = [run_d18, run_d17, run_d16]

    def _build_supply_chain_abend_run(
        self, entry: SyntheticDagCatalogEntry, expected_records: int
    ) -> DagRun:
        trigger = MainframeTriggerEvent(
            jes_job_name=entry.jes_job_name,
            jes_job_id="JOB43001",
            jcl_proc=entry.jcl_proc,
            lpar=entry.lpar,
            dataset_name=f"{entry.dataset_prefix}.D261218",
            landing_uri=f"{entry.landing_prefix}/dt=2026-12-18/part-000.dat",
            transport=entry.transport,
            scheduled_utc="2026-12-18T03:30:00Z",
            completed_utc="2026-12-18T03:49:11Z",
            return_code="ABEND S0C7",
            status="abend",
            delay_minutes=19,
            record_count=14210,
            expected_min_records=expected_records,
            diagnostic_note=(
                "STEP030 (COBOL PGM NSREPL02) abended with S0C7 (packed-decimal data exception on "
                "SKU_CASE_PACK field in DC-19 delta). Partial flat file landed before SFTP close."
            ),
        )
        tasks = [
            TaskInstance(
                task_id=entry.sensor_task_id,
                operator="S3KeySensor",
                state="success",
                try_number=1,
                max_tries=3,
                start_utc="2026-12-18T04:00:00Z",
                end_utc="2026-12-18T04:00:38Z",
                duration_seconds=38.0,
                upstream_task_ids=[],
                log_excerpt=(
                    "[WARN] File detected at s3://northstar-landing-prod/supply-chain/replenishment/dt=2026-12-18/part-000.dat "
                    "but trailer control record is missing (bytes=1,984,220)."
                ),
            ),
            TaskInstance(
                task_id="validate_staging_schema",
                operator="PythonOperator",
                state="failed",
                try_number=3,
                max_tries=3,
                start_utc="2026-12-18T04:00:42Z",
                end_utc="2026-12-18T04:06:15Z",
                duration_seconds=333.0,
                upstream_task_ids=[entry.sensor_task_id],
                log_excerpt=(
                    "[ERROR] RowCountContractError: Received 14,210 rows, below minimum floor 184,000.\n"
                    "[ERROR] Missing EOF trailer record 'TRL99999'. Upstream JES JOB43001 reported ABEND S0C7.\n"
                    "[ERROR] Halting pipeline to prevent partial replenishment overwrite across 42 DCs."
                ),
            ),
            TaskInstance(
                task_id="load_dc_allocations",
                operator="SqlTransformOperator",
                state="upstream_failed",
                try_number=0,
                max_tries=3,
                start_utc=None,
                end_utc=None,
                duration_seconds=None,
                upstream_task_ids=["validate_staging_schema"],
                log_excerpt="[INFO] Marked upstream_failed due to validate_staging_schema failure.",
            ),
            TaskInstance(
                task_id="publish_business_dataset",
                operator="PublishDatasetOperator",
                state="upstream_failed",
                try_number=0,
                max_tries=2,
                start_utc=None,
                end_utc=None,
                duration_seconds=None,
                upstream_task_ids=["load_dc_allocations"],
                log_excerpt="[INFO] Skipped publication; previous day allocation snapshot remains active.",
            ),
        ]
        return DagRun(
            run_id="scheduled__2026-12-18T04:00:00+00:00",
            dag_id=entry.dag_id,
            logical_date_utc="2026-12-18T04:00:00Z",
            start_utc="2026-12-18T04:00:00Z",
            end_utc="2026-12-18T04:06:18Z",
            state="failed",
            sla_missed=True,
            sla_target_utc="2026-12-18T05:00:00Z",
            trigger_type=entry.trigger_type,
            mainframe_trigger=trigger,
            tasks=tasks,
        )

    def _build_finance_retry_run(
        self, entry: SyntheticDagCatalogEntry, expected_records: int
    ) -> DagRun:
        trigger = MainframeTriggerEvent(
            jes_job_name=entry.jes_job_name,
            jes_job_id="JOB43014",
            jcl_proc=entry.jcl_proc,
            lpar=entry.lpar,
            dataset_name=f"{entry.dataset_prefix}.D261218",
            landing_uri=f"{entry.landing_prefix}/dt=2026-12-18/gl_postings.parquet",
            transport=entry.transport,
            scheduled_utc="2026-12-18T03:15:00Z",
            completed_utc="2026-12-18T04:02:19Z",
            return_code="RC=0004",
            status="delayed",
            delay_minutes=47,
            record_count=expected_records + 840,
            expected_min_records=expected_records,
            diagnostic_note=(
                "JES job waited 47 min on DB2 tablespace lock contention during POS rollover; "
                "completed with warning RC=0004 (12 late-arriving register batches appended)."
            ),
        )
        tasks = [
            TaskInstance(
                task_id=entry.sensor_task_id,
                operator="MqEventSensor",
                state="success",
                try_number=1,
                max_tries=3,
                start_utc="2026-12-18T03:30:00Z",
                end_utc="2026-12-18T04:02:45Z",
                duration_seconds=1965.0,
                upstream_task_ids=[],
                log_excerpt=(
                    "[WARN] MQ completion event arrived 47 min past expected window (JES=JOB43014, RC=0004)."
                ),
            ),
            TaskInstance(
                task_id="validate_staging_schema",
                operator="PythonOperator",
                state="success",
                try_number=1,
                max_tries=3,
                start_utc="2026-12-18T04:02:50Z",
                end_utc="2026-12-18T04:05:12Z",
                duration_seconds=142.0,
                upstream_task_ids=[entry.sensor_task_id],
                log_excerpt="[INFO] GL postings schema validated (97,340 rows, balanced debit/credit).",
            ),
            TaskInstance(
                task_id="reconcile_subledger_totals",
                operator="SqlTransformOperator",
                state="up_for_retry",
                try_number=2,
                max_tries=4,
                start_utc="2026-12-18T04:05:20Z",
                end_utc="2026-12-18T04:11:44Z",
                duration_seconds=384.0,
                upstream_task_ids=["validate_staging_schema"],
                log_excerpt=(
                    "[WARN] Attempt 2/4 failed with WarehouseLockTimeoutError on mart.gl_subledger_daily.\n"
                    "[INFO] Scheduled for automatic retry #3 in 300s; SLA target 04:30:00Z at risk."
                ),
            ),
            TaskInstance(
                task_id="publish_business_dataset",
                operator="PublishDatasetOperator",
                state="queued",
                try_number=0,
                max_tries=2,
                start_utc=None,
                end_utc=None,
                duration_seconds=None,
                upstream_task_ids=["reconcile_subledger_totals"],
                log_excerpt="[INFO] Waiting on reconcile_subledger_totals completion.",
            ),
        ]
        return DagRun(
            run_id="scheduled__2026-12-18T03:30:00+00:00",
            dag_id=entry.dag_id,
            logical_date_utc="2026-12-18T03:30:00Z",
            start_utc="2026-12-18T03:30:00Z",
            end_utc=None,
            state="up_for_retry",
            sla_missed=True,
            sla_target_utc="2026-12-18T04:30:00Z",
            trigger_type=entry.trigger_type,
            mainframe_trigger=trigger,
            tasks=tasks,
        )

    def _build_logistics_missing_trigger_run(
        self, entry: SyntheticDagCatalogEntry, expected_records: int
    ) -> DagRun:
        trigger = MainframeTriggerEvent(
            jes_job_name=entry.jes_job_name,
            jes_job_id="JOB43022",
            jcl_proc=entry.jcl_proc,
            lpar=entry.lpar,
            dataset_name=f"{entry.dataset_prefix}.D261218",
            landing_uri=f"{entry.landing_prefix}/dt=2026-12-18/carrier_waves.dat",
            transport=entry.transport,
            scheduled_utc="2026-12-18T03:45:00Z",
            completed_utc=None,
            return_code="RC=0012",
            status="missing",
            delay_minutes=95,
            record_count=0,
            expected_min_records=expected_records,
            diagnostic_note=(
                "Managed SFTP transfer step XFER020 failed with RC=0012 (remote gateway connection reset). "
                "Dataset exists on ZNS2 tape/DASD but landing object never arrived in S3."
            ),
        )
        tasks = [
            TaskInstance(
                task_id=entry.sensor_task_id,
                operator="S3KeySensor",
                state="failed",
                try_number=2,
                max_tries=2,
                start_utc="2026-12-18T04:15:00Z",
                end_utc="2026-12-18T05:15:04Z",
                duration_seconds=3604.0,
                upstream_task_ids=[],
                log_excerpt=(
                    "[ERROR] AirflowSensorTimeout: Timed out after 3600s polling "
                    "s3://northstar-landing-prod/logistics/carrier-waves/dt=2026-12-18/carrier_waves.dat.\n"
                    "[ERROR] Upstream JES JOB43022 (NSLG030J) reported RC=0012 on SFTP transfer step XFER020."
                ),
            ),
            TaskInstance(
                task_id="validate_staging_schema",
                operator="PythonOperator",
                state="upstream_failed",
                try_number=0,
                max_tries=3,
                upstream_task_ids=[entry.sensor_task_id],
                log_excerpt="[INFO] Marked upstream_failed; sensor timed out.",
            ),
            TaskInstance(
                task_id="build_carrier_dispatch_waves",
                operator="SqlTransformOperator",
                state="upstream_failed",
                try_number=0,
                max_tries=3,
                upstream_task_ids=["validate_staging_schema"],
                log_excerpt="[INFO] Marked upstream_failed; dispatch wave build blocked.",
            ),
            TaskInstance(
                task_id="publish_business_dataset",
                operator="PublishDatasetOperator",
                state="upstream_failed",
                try_number=0,
                max_tries=2,
                upstream_task_ids=["build_carrier_dispatch_waves"],
                log_excerpt="[INFO] Carrier dispatch portal remains on fallback manual wave queue.",
            ),
        ]
        return DagRun(
            run_id="scheduled__2026-12-18T04:15:00+00:00",
            dag_id=entry.dag_id,
            logical_date_utc="2026-12-18T04:15:00Z",
            start_utc="2026-12-18T04:15:00Z",
            end_utc="2026-12-18T05:15:06Z",
            state="failed",
            sla_missed=True,
            sla_target_utc="2026-12-18T05:00:00Z",
            trigger_type=entry.trigger_type,
            mainframe_trigger=trigger,
            tasks=tasks,
        )

    def list_dags(
        self,
        *,
        state: str | None = None,
        domain: str | None = None,
        has_sla_miss: bool | None = None,
    ) -> list[DagSummary]:
        summaries: list[DagSummary] = []
        for entry in CATALOG:
            latest = self._runs_by_dag[entry.dag_id][0]
            failed_tasks = sum(1 for t in latest.tasks if t.state == "failed")
            retrying_tasks = sum(1 for t in latest.tasks if t.state == "up_for_retry")
            summary = DagSummary(
                dag_id=entry.dag_id,
                domain=entry.domain,
                owner_team=entry.owner_team,
                schedule=entry.schedule,
                is_paused=False,
                description=entry.description,
                business_consumer=entry.business_consumer,
                criticality=entry.criticality,
                latest_run_id=latest.run_id,
                latest_state=latest.state,
                latest_sla_missed=latest.sla_missed,
                mainframe_job=latest.mainframe_trigger.jes_job_name,
                mainframe_return_code=latest.mainframe_trigger.return_code,
                mainframe_trigger_status=latest.mainframe_trigger.status,
                failed_task_count=failed_tasks,
                retrying_task_count=retrying_tasks,
            )
            if state and summary.latest_state != state:
                continue
            if domain and summary.domain != domain:
                continue
            if has_sla_miss is not None and summary.latest_sla_missed != has_sla_miss:
                continue
            summaries.append(summary)
        return summaries

    def get_catalog_entry(self, dag_id: str) -> SyntheticDagCatalogEntry | None:
        return self._catalog.get(dag_id)

    def list_dag_runs(self, dag_id: str, *, state: str | None = None) -> list[DagRun] | None:
        runs = self._runs_by_dag.get(dag_id)
        if runs is None:
            return None
        if state:
            return [r for r in runs if r.state == state]
        return list(runs)

    def get_dag_run(self, dag_id: str, run_id: str | None = None) -> DagRun | None:
        runs = self._runs_by_dag.get(dag_id)
        if not runs:
            return None
        if run_id is None:
            return runs[0]
        for run in runs:
            if run.run_id == run_id:
                return run
        return None

    def build_hybrid_lineage(self, dag_id: str, run_id: str | None = None) -> HybridLineageRecord | None:
        entry = self._catalog.get(dag_id)
        run = self.get_dag_run(dag_id, run_id=run_id)
        if entry is None or run is None:
            return None

        mf = run.mainframe_trigger
        sensor = next((t for t in run.tasks if t.task_id == entry.sensor_task_id), run.tasks[0])
        failed_tasks = [t for t in run.tasks if t.state == "failed"]
        retrying_tasks = [t for t in run.tasks if t.state == "up_for_retry"]

        if mf.status == "abend":
            overall: Literal["healthy", "degraded", "critical"] = "critical"
            bottleneck_stage = "mainframe_jes_job"
            bottleneck_summary = (
                f"Upstream z/OS job {mf.jes_job_name} ({mf.jes_job_id}) abended ({mf.return_code}), "
                f"producing truncated dataset ({mf.record_count:,}/{mf.expected_min_records:,} rows) "
                f"and failing Airflow task {failed_tasks[0].task_id if failed_tasks else 'validate_staging_schema'}."
            )
        elif mf.status == "missing":
            overall = "critical"
            bottleneck_stage = "landing_artifact"
            bottleneck_summary = (
                f"Mainframe transfer {mf.jes_job_name} ({mf.return_code}) did not deliver {mf.landing_uri}; "
                f"Airflow sensor {sensor.task_id} timed out after 3600s."
            )
        elif mf.status == "delayed" or retrying_tasks:
            overall = "degraded"
            bottleneck_stage = "airflow_dag" if retrying_tasks else "mainframe_jes_job"
            bottleneck_summary = (
                f"Mainframe trigger delayed +{mf.delay_minutes}m ({mf.return_code}); "
                f"Airflow task {retrying_tasks[0].task_id if retrying_tasks else 'pipeline'} retrying under SLA pressure."
            )
        elif failed_tasks:
            overall = "critical"
            bottleneck_stage = "airflow_dag"
            bottleneck_summary = f"Airflow task {failed_tasks[0].task_id} failed."
        else:
            overall = "healthy"
            bottleneck_stage = None
            bottleneck_summary = None

        landing_status = (
            "missing"
            if mf.status == "missing"
            else ("truncated" if mf.status == "abend" else ("delayed" if mf.status == "delayed" else "verified"))
        )
        consumer_status = (
            "impacted_stale"
            if overall == "critical"
            else ("sla_at_risk" if overall == "degraded" else "fresh")
        )

        nodes = [
            HybridLineageNode(
                stage="mainframe_jes_job",
                node_id=f"{mf.lpar}:{mf.jes_job_name}:{mf.jes_job_id}",
                label=f"z/OS {mf.jes_job_name} ({mf.return_code})",
                status=mf.status,
                details={
                    "jes_job_id": mf.jes_job_id,
                    "jcl_proc": mf.jcl_proc,
                    "lpar": mf.lpar,
                    "dataset_name": mf.dataset_name,
                    "delay_minutes": mf.delay_minutes,
                    "diagnostic_note": mf.diagnostic_note,
                },
            ),
            HybridLineageNode(
                stage="landing_artifact",
                node_id=mf.landing_uri,
                label=f"{mf.transport} Landing ({mf.record_count:,} rows)",
                status=landing_status,
                details={
                    "transport": mf.transport,
                    "landing_uri": mf.landing_uri,
                    "record_count": mf.record_count,
                    "expected_min_records": mf.expected_min_records,
                },
            ),
            HybridLineageNode(
                stage="airflow_sensor",
                node_id=f"{entry.dag_id}.{sensor.task_id}",
                label=f"Sensor: {sensor.task_id}",
                status=sensor.state,
                details={
                    "operator": sensor.operator,
                    "try_number": sensor.try_number,
                    "duration_seconds": sensor.duration_seconds,
                },
            ),
            HybridLineageNode(
                stage="airflow_dag",
                node_id=f"{entry.dag_id}@{run.run_id}",
                label=f"Airflow DAG: {entry.dag_id}",
                status=run.state,
                details={
                    "run_id": run.run_id,
                    "sla_missed": run.sla_missed,
                    "sla_target_utc": run.sla_target_utc,
                    "task_count": len(run.tasks),
                    "failed_tasks": [t.task_id for t in failed_tasks],
                    "retrying_tasks": [t.task_id for t in retrying_tasks],
                },
            ),
            HybridLineageNode(
                stage="business_consumer",
                node_id=f"consumer:{entry.domain}",
                label=entry.business_consumer,
                status=consumer_status,
                details={
                    "domain": entry.domain,
                    "owner_team": entry.owner_team,
                    "criticality": entry.criticality,
                },
            ),
        ]

        return HybridLineageRecord(
            dag_id=entry.dag_id,
            domain=entry.domain,
            run_id=run.run_id,
            overall_health=overall,
            bottleneck_stage=bottleneck_stage,
            bottleneck_summary=bottleneck_summary,
            nodes=nodes,
        )

    def list_all_lineages(self) -> list[HybridLineageRecord]:
        result: list[HybridLineageRecord] = []
        for entry in CATALOG:
            lineage = self.build_hybrid_lineage(entry.dag_id)
            if lineage is not None:
                result.append(lineage)
        return result
