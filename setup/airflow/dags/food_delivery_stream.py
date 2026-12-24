from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PYTHON = "/opt/airflow/pipeline_venv/bin/python"
PROJECT = "/opt/airflow/project"

with DAG(
    dag_id="food_delivery_stream",
    schedule="@continuous",  # a new run starts as soon as the previous one ends
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Cairo"),
    catchup=False,
    max_active_runs=1,
):
    BashOperator(
        task_id="consume_and_upload",
        bash_command=f"{PYTHON} {PROJECT}/extract_data/stream/consumer.py",
        retries=3,
        retry_delay=timedelta(seconds=30),
    )