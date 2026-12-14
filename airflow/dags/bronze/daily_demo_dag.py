"""Opt-in synthetic source for the Docker demo. Runs before Bronze at 02:00 ICT."""

import subprocess
import sys
from datetime import date, timedelta

from cob_dt import cob_dt_from_context, daily_start_date

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.operators.python import PythonOperator

DAG_ID = "daily_demo_source"


def generate_day(**context):
    first = Variable.get("banking_demo_first_day", default_var="")
    day = date.fromisoformat(cob_dt_from_context(context))
    if not first or day < date.fromisoformat(first):
        raise AirflowSkipException("Demo source disabled or before its first business day")
    subprocess.run(
        [
            sys.executable,
            "-m",
            "data_generator.daily",
            "--day",
            day.isoformat(),
            "--qr-worker",
            "banking-spark-worker-1",
        ],
        cwd="/opt/project",
        check=True,
        timeout=600,
    )


def publish_settlement(**context):
    if "/opt/project" not in sys.path:
        sys.path.append("/opt/project")
    from data_generator.settlement import deliver

    deliver(date.fromisoformat(cob_dt_from_context(context)))


with DAG(
    DAG_ID,
    start_date=daily_start_date(),
    schedule_interval="30 0 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["demo", "source"],
) as dag:
    source = PythonOperator(
        task_id="generate_day",
        python_callable=generate_day,
        retries=2,
        retry_delay=timedelta(minutes=2),
    )
    settlement = PythonOperator(
        task_id="publish_settlement",
        python_callable=publish_settlement,
        retries=2,
        retry_delay=timedelta(minutes=2),
    )
    source >> settlement
