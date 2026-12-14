"""Only mounted in the isolated Airflow HA lab."""

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG("air_ha_probe", start_date=datetime(2024, 1, 1), schedule=None, catchup=False) as dag:
    first = BashOperator(
        task_id="barrier", bash_command="sleep 12", queue="worker1", retries=2, retry_delay=timedelta(seconds=5)
    )
    first >> BashOperator(
        task_id="receipt", bash_command="sleep 1", queue="worker2", retries=3, retry_delay=timedelta(seconds=10)
    )
