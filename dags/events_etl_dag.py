"""
Airflow DAG orchestrating the daily Spark ETL.

Flow: check raw data has landed -> run Spark ETL -> validate gold output -> notify.
The Spark job runs via SparkSubmitOperator in a real deployment; here it's shown with
a PythonOperator calling the same pipeline module so the DAG is self-contained.

This file is illustrative of orchestration structure — it imports airflow, which is a
deployment dependency, not required to run the pipeline itself.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}


def _run_etl(**context):
    import sys, os
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
    from pipeline import run
    ds = context["ds"]
    stats = run(raw_path=f"data/raw/dt={ds}", out_path=f"output/dt={ds}")
    # push row counts to XCom for the validation task
    context["ti"].xcom_push(key="stats", value=stats)


def _validate(**context):
    stats = context["ti"].xcom_pull(key="stats", task_ids="run_spark_etl")
    # simple data-quality gate: silver must retain most of bronze
    retention = stats["silver_rows"] / max(stats["bronze_rows"], 1)
    if retention < 0.80:
        raise ValueError(f"Silver retention {retention:.2%} below 80% — investigate.")
    print(f"Validation OK: {stats['silver_rows']:,} clean rows, "
          f"{stats['quarantined_rows']:,} quarantined.")


with DAG(
    dag_id="events_daily_etl",
    default_args=default_args,
    description="Daily event ETL: bronze -> silver -> gold with a quality gate",
    schedule="30 4 * * *",              # 04:30 UTC daily
    start_date=datetime(2024, 6, 1),
    catchup=False,
    tags=["spark", "etl"],
) as dag:

    wait_for_data = FileSensor(
        task_id="wait_for_raw_data",
        filepath="data/raw/dt={{ ds }}/events.json",
        poke_interval=300,
        timeout=3600,
        mode="reschedule",             # release the worker slot between pokes
    )

    run_etl = PythonOperator(task_id="run_spark_etl", python_callable=_run_etl)
    validate = PythonOperator(task_id="validate_output", python_callable=_validate)

    wait_for_data >> run_etl >> validate
