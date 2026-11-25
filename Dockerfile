# Airflow 3.4 plus a separate virtualenv for the pipeline (requests, Snowflake, DuckDB, dbt).
# Airflow and dbt pin many of the same libraries; keeping the pipeline in its own venv means
# they can never conflict. The DAG's tasks call /opt/airflow/pipeline-venv/bin/python.
FROM apache/airflow:3.4.0-python3.11

USER airflow
COPY requirements.txt /tmp/pipeline-requirements.txt
RUN python -m venv /opt/airflow/pipeline-venv \
 && /opt/airflow/pipeline-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/airflow/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/pipeline-requirements.txt \
 && /opt/airflow/pipeline-venv/bin/dbt --version
