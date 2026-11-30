# =============================================================================
# MARINEFLOW - Airflow image
# orchestration/Dockerfile
#
# dbt runs in its own virtual environment (/home/airflow/dbt-venv), so its dependencies never touch Airflow's.
# The DAG calls that dbt binary from BashOperator tasks, inside the scheduler (LocalExecutor).
# Versions: the same as requirements-dbt.txt (a test keeps them equal). dbt 1.12 needs Python >= 3.10, hence the
# python3.11 variant of the Airflow image.
# =============================================================================
FROM apache/airflow:2.8.1-python3.11

RUN python -m venv /home/airflow/dbt-venv \
 && PIP_USER=false /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
    dbt-core==1.12.7 \
    dbt-bigquery==1.12.4
