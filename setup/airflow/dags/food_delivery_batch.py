from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PYTHON = "/opt/airflow/pipeline_venv/bin/python"
PROJECT = "/opt/airflow/project"

with DAG(
    dag_id="food_delivery_batch",
    schedule="0 12 * * *",  # every day at 12:00 noon, Cairo time
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Cairo"),
    catchup=False,
    max_active_runs=1,
):
    BashOperator(
        task_id="batch_extract",
        bash_command=f"{PYTHON} {PROJECT}/extract_data/batch/batch_extract.py",
        retries=2,
        retry_delay=timedelta(minutes=2),
    )