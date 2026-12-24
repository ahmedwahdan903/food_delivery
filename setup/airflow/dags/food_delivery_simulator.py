from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PYTHON = "/opt/airflow/pipeline_venv/bin/python"
PROJECT = "/opt/airflow/project"

with DAG(
    dag_id="food_delivery_simulator",
    schedule="@once",  # starts once, then keeps sending until all orders are sent
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Cairo"),
    catchup=False,
    max_active_runs=1,
):
    BashOperator(
        task_id="simulator",
        # cd: the simulator uses paths relative to the project folder
        bash_command=f"cd {PROJECT} && {PYTHON} -u simulator/simulator.py",
        retries=10,
        retry_delay=timedelta(seconds=30),
    )