import os
import smtplib
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from urllib.parse import parse_qs

from airflow.sdk import DAG
from airflow.models.param import Param
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

SRC = "/opt/airflow/project/src"
PY = "/home/airflow/venvs/pipeline/bin/python"
DBT = "/home/airflow/venvs/dbt/bin/dbt"

DS = "{{ ds }}"
START = "{{ [macros.ds_add(ds, -2), '2026-10-01'] | max }}"  # lookback, clamped
SHEETS_DS = "{{ params.sheets_ds }}"
COURIERS_DS = "{{ params.couriers_ds }}"


def send_alert(context):
    """Runs only when a task has finally failed (after its retries)."""
    ti = context["ti"]
    msg = EmailMessage()
    msg["Subject"] = f"CDEBite FAILED: {ti.task_id} (ds={context.get('ds')})"
    msg["From"] = "airflow@cdebite.local"
    msg["To"] = "data-alerts@cdebite.local"
    msg.set_content(f"Run: {context['run_id']}\nError: {context.get('exception')}")
    with smtplib.SMTP("mailpit", 1025, timeout=10) as smtp:
        smtp.send_message(msg)


def check_sas():
    now = datetime.now(timezone.utc)
    for name in ("ADLS_SAS_WRITER", "ADLS_SAS_READER"):
        se = parse_qs(os.environ[name].lstrip("?")).get("se")  # expiry inside the token
        if not se:
            raise ValueError(f"{name}: no expiry found")
        expiry = datetime.fromisoformat(se[0].replace("Z", "+00:00"))
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=timezone.utc)
        if expiry <= now:
            raise ValueError(f"{name} expired on {expiry:%Y-%m-%d}")
        if expiry - now < timedelta(days=7):
            print(f"WARNING: {name} expires on {expiry:%Y-%m-%d}")
        else:
            print(f"{name} OK until {expiry:%Y-%m-%d}")


def run_script(task_id, folder, command):
    return BashOperator(task_id=task_id, bash_command=f"cd {SRC}/{folder} && {PY} {command}")


with DAG(
    dag_id="cdebite_daily",
    schedule="@daily",
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    end_date=datetime(2026, 10, 31, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
    params={
        "sheets_ds": Param("2026-12-11", type="string", format="date"),
        "couriers_ds": Param("2026-12-12", type="string", format="date"),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": send_alert,
    },
) as dag:
    preflight = PythonOperator(task_id="preflight_sas_check", python_callable=check_sas, retries=0)

    extracts = [
        run_script("extract_s3", "extractors", f"s3_to_raw.py {START} {DS}"),
        run_script("extract_sheets", "extractors", f"sheets_to_raw.py {SHEETS_DS}"),
        run_script("extract_postgres_couriers", "extractors",
                   f"postgres_to_raw.py couriers {COURIERS_DS}"),
    ]
    for table in ("users", "restaurants", "orders", "order_items", "payments"):
        extracts.append(run_script(f"extract_postgres_{table}", "extractors",
                                   f"postgres_to_raw.py {table} {START} {DS}"))

    load = BashOperator(
        task_id="load_snowflake",
        bash_command=(
            f"cd {SRC}/snowflake"
            f" && {PY} load_all.py --from {START} --to {DS}"
            f" && {PY} load_all.py --source sheets --from {SHEETS_DS} --to {SHEETS_DS}"
            f" && {PY} load_all.py --source postgres --entity couriers"
            f" --from {COURIERS_DS} --to {COURIERS_DS}"
        ),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{DBT} build --project-dir /opt/airflow/project/dbt"
            " --profiles-dir /opt/airflow/project/dbt"
            " --target-path /tmp/dbt_target --log-path /tmp/dbt_logs"
        ),
    )

    preflight >> extracts >> load >> dbt_build