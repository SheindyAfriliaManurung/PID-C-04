"""Scheduled Pandas ETL for hospital telemetry."""

from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
import pendulum

from src.etl import run_etl


with DAG(
    dag_id="hospital_cold_chain_etl",
    description="Validate raw hospital Deliveries and load warehouse facts",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "pid-team",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["pid", "hospital", "cold-chain"],
) as dag:
    PythonOperator(
        task_id="validate_transform_and_load",
        python_callable=run_etl,
    )
