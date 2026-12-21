FROM apache/airflow:3.0.6

USER airflow
ENV PIPELINE_VENV=/home/airflow/venvs/pipeline \
    DBT_VENV=/home/airflow/venvs/dbt

COPY requirements.txt requirements-dbt.txt /tmp/
RUN python -m venv $PIPELINE_VENV \
 && $PIPELINE_VENV/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && python -m venv $DBT_VENV \
 && $DBT_VENV/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

COPY --chown=airflow:root src  /opt/airflow/project/src
COPY --chown=airflow:root dbt  /opt/airflow/project/dbt
COPY --chown=airflow:root airflow/dags /opt/airflow/dags