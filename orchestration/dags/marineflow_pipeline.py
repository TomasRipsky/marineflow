# =============================================================================
# MARINEFLOW — Airflow Pipeline DAG
# orchestration/dags/marineflow_pipeline.py
#
# Orchestrates the hourly Gold materialization pipeline.
#
# What this DAG does NOT do:
#   - Launch Bronze or Silver Spark jobs — these run as continuous Structured
#     Streaming processes (Docker locally, Dataproc in production). They are
#     not batch jobs with a start/end and should not be managed by Airflow.
#   - Compact the lake. The lake-maintenance service runs Delta OPTIMIZE
#     hourly and VACUUM daily (processing/marineflow/run.py maintain).
#
# What this DAG DOES:
#   - Verify new Silver data has arrived since the last run
#   - Check Silver freshness with `dbt source freshness` (a side task: a warning or an
#     error there never blocks the gold run)
#   - Rebuild the staging views (stg_vessel_metadata, stg_vessel_positions), so a change to
#     them (or to the Silver schema they read) reaches BigQuery; nothing else rebuilds a view
#   - Build the shared intermediate tables (each vessel's previous ping, steps between pings)
#   - Run dbt to materialize the marts (daily summaries, detectors, risk score, DQ metrics)
#   - Run the dbt data tests (unit tests run in CI, not here)
#
# Schedule: every hour at :05 (gives Silver ~5 min to process the latest data)
#
# Production note:
#   In production the BashOperator dbt tasks would be replaced with
#   a DbtCloudRunJobOperator or KubernetesPodOperator running dbt in a
#   dedicated container. For local development BashOperator is sufficient.
#
# Task graph:
#
#   check_silver_data_arrived ──► dbt_source_freshness   (side branch, never blocks)
#             │
#        dbt_staging
#             │
#      dbt_intermediate
#             │
#   ┌─────────┼──────────────┬──────────────┐
#   │         │              │              │
# dbt_batch  dbt_dark   dbt_speed   dbt_loitering      (parallel)
#   │  └──────┴──────────────┼──────────────┘
#   │                        │
# dbt_erratic          dbt_risk_score
#   └────────────┬───────────┘
#                │
#             dbt_test
# =============================================================================

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import ShortCircuitOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago


# =============================================================================
# Configuration
# =============================================================================

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "marineflow-489815")
GCS_BUCKET     = os.getenv("GCS_BUCKET", "marineflow-lake-marineflow-489815")

# Path to dbt project inside the Airflow container
# Mounted via docker-compose volume: ./transformation/dbt → /opt/airflow/dbt
DBT_DIR        = "/opt/airflow/dbt"
DBT_PROFILES   = "/opt/airflow/dbt"


# =============================================================================
# Default args
# =============================================================================

default_args = {
    "owner":            "marineflow",
    "retries":          2,
    "retry_delay":      timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "email_on_failure": False,
    "email_on_retry":   False,
}


# =============================================================================
# Task functions
# =============================================================================

def check_silver_data_arrived(**context) -> bool:
    """
    Verify that Silver has written new data recently: look for Parquet files in
    silver/vessel_positions/ updated in the last 2 hours. If there are none, the
    DAG run is short-circuited.

    This prevents dbt from running when Silver has no new data to process
    (e.g. if the Spark job is temporarily stopped).
    """
    from google.cloud import storage
    from datetime import timezone

    client       = storage.Client(project=GCP_PROJECT_ID)
    bucket       = client.bucket(GCS_BUCKET)
    prefix       = "silver/vessel_positions/"
    cutoff       = datetime.now(timezone.utc) - timedelta(hours=2)

    blobs = client.list_blobs(GCS_BUCKET, prefix=prefix)
    recent = [b for b in blobs if b.updated and b.updated > cutoff]

    if recent:
        context["task_instance"].log.info(
            f"Found {len(recent)} Silver files updated since {cutoff.isoformat()}"
        )
        return True
    else:
        context["task_instance"].log.warning(
            f"No Silver files updated since {cutoff.isoformat()} — skipping Gold run"
        )
        return False


# =============================================================================
# DAG
# =============================================================================

with DAG(
    dag_id="marineflow_pipeline",
    description="Hourly Gold materialization (dbt run + test)",
    schedule_interval="5 * * * *",
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["marineflow", "gold", "dbt"],
    doc_md="""
## MarineFlow Hourly Pipeline

Runs every hour at :05 to materialize Gold models from the latest Silver data.

Bronze and Silver Spark jobs run as **continuous Structured Streaming processes**
and are not managed by this DAG. In production they would run on Dataproc;
locally they run in dedicated Docker containers.

### Task flow
1. **check_silver_data_arrived** — verify Silver has new data (last 2h)
2. **dbt_source_freshness** — Silver freshness (warn 15 min, error 60 min); a side task that never blocks
3. **dbt_staging** — the staging views
4. **dbt_intermediate** — seed `world_port_index`, then `int_ingestion_hours`, `int_position_ports` and `int_vessel_last_ping_daily`, then `int_position_steps`
5. **dbt_batch_models** — `vessel_activity_summary`, `port_traffic`, `dq_daily_metrics`
6. **dbt_dark_events / dbt_speed_anomalies / dbt_loitering** — detectors, in parallel
7. **dbt_erratic_course** — reads `vessel_activity_summary`
8. **dbt_risk_score** — the three detectors plus the activity summary
9. **dbt_test** — data tests (failures stored in `marineflow_dq`)

### Lake compaction
Not part of this DAG. The `lake-maintenance` service runs Delta `OPTIMIZE` hourly
and `VACUUM` daily on the lake tables (`processing/marineflow/run.py maintain`).

### Production upgrade path
Replace `BashOperator` dbt tasks with `KubernetesPodOperator` or
`DbtCloudRunJobOperator` for containerized, isolated dbt execution.
Run the lake maintenance as a scheduled Dataproc job, or use Delta Lake
automatic compaction.
    """,
) as dag:

    # ── 1. Check Silver data ───────────────────────────────────────────────
    check_silver = ShortCircuitOperator(
        task_id="check_silver_data_arrived",
        python_callable=check_silver_data_arrived,
        provide_context=True,
        doc_md="Short-circuit if Silver has no new data — prevents unnecessary dbt runs.",
    )

    DBT = "/home/airflow/dbt-venv/bin/dbt"  # its own venv in the image (orchestration/Dockerfile)
    DBT_CMD = f"cd {DBT_DIR} && {DBT} {{}} --profiles-dir {DBT_PROFILES} --target prod"

    # ── 1b. dbt — source freshness (side branch) ───────────────────────────
    # Nothing waits on this task, so a stale-Silver error shows up red in Airflow without
    # stopping the gold run.
    dbt_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=DBT_CMD.format("source freshness"),
        retries=0,
        doc_md="Warn when Silver is 15 min old, error at 60 min. Does not block the gold run.",
    )

    # ── 1c. dbt — staging views ────────────────────────────────────────────
    # dbt does not rebuild a view that is only referenced, so without this task a change to a
    # view (or a renamed Silver column) never reaches BigQuery and every model fails on it.
    dbt_staging = BashOperator(
        task_id="dbt_staging",
        bash_command=DBT_CMD.format("run --select stg_vessel_metadata stg_vessel_positions"),
        doc_md="Rebuild the staging views (deduplicated Silver positions, latest metadata per vessel).",
    )

    # ── 1d. dbt — intermediate tables shared by every mart ─────────────────
    dbt_intermediate = BashOperator(
        task_id="dbt_intermediate",
        # The port catalogue seed is reloaded first (a load job, free): int_position_ports reads it.
        bash_command=DBT_CMD.format("seed --select world_port_index") + " && "
        + DBT_CMD.format("run --select int_ingestion_hours int_position_ports int_vessel_last_ping_daily int_position_steps"),
        doc_md="Port catalogue seed, hours the pipeline was ingesting, the nearest port of each position, each vessel's "
               "last ping per day, then every position with its previous ping.",
    )

    # ── 2. dbt — daily models ──────────────────────────────────────────────
    dbt_batch = BashOperator(
        task_id="dbt_batch_models",
        bash_command=DBT_CMD.format(
            "run --select vessel_activity_summary port_traffic dq_daily_metrics"
        ),
        doc_md="Daily summaries per vessel and port, and the data quality metrics.",
    )

    # ── 3. dbt — incremental detection models ─────────────────────────────
    # Run in parallel — all read int_position_steps
    dbt_dark = BashOperator(
        task_id="dbt_dark_events",
        bash_command=DBT_CMD.format("run --select vessel_dark_events"),
        doc_md="Detect AIS gaps (silence of at least ais_gap_minutes).",
    )

    dbt_speed = BashOperator(
        task_id="dbt_speed_anomalies",
        bash_command=DBT_CMD.format("run --select vessel_speed_anomalies"),
        doc_md="Detect position jumps, speeds above the type limit and sudden speed changes.",
    )

    dbt_loitering = BashOperator(
        task_id="dbt_loitering",
        bash_command=DBT_CMD.format("run --select vessel_loitering"),
        doc_md="Detect loitering sessions: slow movement in one cell outside port zones.",
    )

    # ── 3b. dbt — erratic course (reads vessel_activity_summary) ───────────
    dbt_erratic = BashOperator(
        task_id="dbt_erratic_course",
        bash_command=DBT_CMD.format("run --select vessel_erratic_course"),
        doc_md="Flag vessels with repeated sharp turns (>10/day). Needs vessel_activity_summary.",
    )

    # ── 4. dbt — risk score (depends on all three detection models) ────────
    dbt_risk = BashOperator(
        task_id="dbt_risk_score",
        bash_command=DBT_CMD.format("run --select vessel_risk_score"),
        doc_md="Bounded 0-100 risk score from AIS gaps, speed anomalies and loitering.",
    )

    # ── 5. dbt test — all models ───────────────────────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=DBT_CMD.format("test --exclude test_type:unit"),
        doc_md="Run the data tests; failures are stored in marineflow_dq. Unit tests run in CI.",
    )

    # ── Dependencies ───────────────────────────────────────────────────────
    check_silver >> dbt_freshness
    check_silver >> dbt_staging >> dbt_intermediate >> [dbt_batch, dbt_dark, dbt_speed, dbt_loitering]
    dbt_batch >> dbt_erratic
    [dbt_batch, dbt_dark, dbt_speed, dbt_loitering] >> dbt_risk
    [dbt_erratic, dbt_risk] >> dbt_test
