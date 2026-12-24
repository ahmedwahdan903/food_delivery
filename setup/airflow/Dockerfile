FROM apache/airflow:3.4.1

# the pipeline libraries live in their own environment, so they never clash with Airflow's
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/airflow/pipeline_venv \
 && /opt/airflow/pipeline_venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt