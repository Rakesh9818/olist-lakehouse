"""Olist e-commerce lakehouse, one run per day of data.

bronze_ingest -> silver_transform -> dbt_snapshot -> dbt_run -> dbt_test -> reconcile -> export_gold

The date window comes from data/landing/window.json (written by scripts/prepare_landing.py).
catchup=True backfills every day in the window, one run at a time.
"""
import json
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator

DATA = Path("/opt/airflow/data")
SPARK_PY = "/opt/airflow/spark_venv/bin/python"
DBT = "/opt/airflow/dbt_venv/bin/dbt"
DBT_ARGS = "--project-dir /opt/airflow/warehouse --profiles-dir /opt/airflow/warehouse"
JOBS = "cd /opt/airflow/jobs && "


def _window():
    try:
        window = json.loads((DATA / "landing" / "window.json").read_text())
        return datetime.fromisoformat(window["start"]), datetime.fromisoformat(window["end"])
    except (OSError, KeyError, ValueError):
        return datetime(2018, 8, 1), datetime(2018, 8, 7)


START, END = _window()

with DAG(
    dag_id="olist_lakehouse_daily",
    description="Olist orders: Bronze/Silver with PySpark, Gold star schema + SCD2 with dbt, tested and reconciled",
    start_date=START,
    end_date=END,
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["lakehouse", "spark", "dbt"],
    doc_md=__doc__,
) as dag:
    bronze = BashOperator(task_id="bronze_ingest", bash_command=JOBS + SPARK_PY + " bronze_ingest.py --ds {{ ds }}")
    silver = BashOperator(task_id="silver_transform", bash_command=JOBS + SPARK_PY + " silver_transform.py")
    snapshot = BashOperator(task_id="dbt_snapshot", bash_command=DBT + " snapshot " + DBT_ARGS)
    dbt_run = BashOperator(
        task_id="dbt_run", bash_command=DBT + " run " + DBT_ARGS + " --vars \"{run_date: '{{ ds }}'}\""
    )
    dbt_test = BashOperator(task_id="dbt_test", bash_command=DBT + " test " + DBT_ARGS)
    reconcile = BashOperator(
        task_id="reconcile", bash_command=JOBS + SPARK_PY + " checks.py reconcile --ds {{ ds }}"
    )
    export_gold = BashOperator(task_id="export_gold", bash_command=JOBS + SPARK_PY + " checks.py export")

    bronze >> silver >> snapshot >> dbt_run >> dbt_test >> reconcile >> export_gold
