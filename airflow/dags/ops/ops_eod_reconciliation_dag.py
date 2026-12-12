"""
Ops DAG — End-of-Day Reconciliation (streaming vs batch).

Tiêu chí nghiệm thu nghiệp vụ ngân hàng: số liệu đường streaming (Debezium CDC
→ Kafka → Bronze CDC → Silver Current) phải KHỚP số liệu đường batch (Spark JDBC
→ Bronze → Silver fact) cho cùng một cob_dt, và cả hai phải khớp nguồn sự thật
là Postgres core.

Chạy cuối ngày, SAU khi Silver và Gold đã xong. Exit non-zero nếu lệch quá
ngưỡng → DAG dừng → phát hiện silent corruption trước khi báo cáo được publish.
"""

from datetime import date, timedelta

import pendulum
from cob_dt import COB_DT, cob_dt_from_context
from etl_flag import make_end_flag_task, make_start_flag_task, upstream_success_sql
from pipeline_run_audit import PipelineRun, insert_run

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook

DAG_ID = "ops_eod_reconciliation_dag"
APPLICATION_PATH = "/opt/project/code_etl/shared/ops/eod_reconciliation.py"
POSTGRES_ETL_CONN_ID = "postgres-etl"


def audit_run(status: str, **context) -> None:
    """Persist one DAG lifecycle row without exposing credentials or row data."""
    task_instance = context["task_instance"]
    start = task_instance.start_date or pendulum.now("Asia/Ho_Chi_Minh")
    completed = pendulum.now("Asia/Ho_Chi_Minh")
    connection = PostgresHook(postgres_conn_id=POSTGRES_ETL_CONN_ID).get_conn()
    try:
        insert_run(
            connection,
            PipelineRun(
                dag_id=DAG_ID,
                task_id=task_instance.task_id,
                status=status,
                cob_dt=date.fromisoformat(cob_dt_from_context(context)),
                execution_time_s=max((completed - start).total_seconds(), 0),
                error_message=str(context.get("exception")) if status == "FAILED" else None,
                started_at=start,
                completed_at=completed,
            ),
        )
    finally:
        connection.close()


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "start_date": pendulum.datetime(2025, 1, 1, tz="Asia/Ho_Chi_Minh"),
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# spark-submit chạy TRONG spark-worker-1: image Airflow chỉ có pyspark wheel,
# không có Iceberg runtime jar → submit từ scheduler chết với "Cannot find
# catalog plugin class for catalog 'lakehouse'". Cùng mô hình mọi Sprint DAG khác.
SPARK_SUBMIT = (
    "/usr/bin/docker exec banking-spark-worker-1 "
    "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client "
    "--conf spark.driver.memory=512m "
    "--conf spark.executor.memory=768m "
    "--conf spark.executor.cores=1"
)

dag = DAG(
    DAG_ID,
    default_args=DEFAULT_ARGS,
    description="End-of-day reconciliation — streaming vs batch must agree",
    schedule_interval="0 22 * * *",  # Daily at 22:00 (Production — end of business day)
    catchup=False,
    max_active_runs=1,  # ghi bảng: hai lượt cùng cob_dt tranh nhau
    max_active_tasks=1,
    tags=["ops", "reconciliation", "governance", "production"],
)

# ---------------------------------------------------------------------------
# Sensors — wait for both representations to be complete
# ---------------------------------------------------------------------------
wait_silver = SqlSensor(
    task_id="wait_silver_all_dag",
    conn_id=POSTGRES_ETL_CONN_ID,
    sql=upstream_success_sql("silver_all_dag", COB_DT),
    poke_interval=120,
    timeout=7200,
    mode="reschedule",
    dag=dag,
)

# Merchant EOD needs the CDC current-state projection as well as batch Silver.
# The consolidation DAG records its completion in the same ops flags table.
wait_cdc_online_transaction = SqlSensor(
    task_id="wait_cdc_online_transaction_consolidation",
    conn_id=POSTGRES_ETL_CONN_ID,
    sql=upstream_success_sql("cdc_consolidation_pipeline", COB_DT),
    poke_interval=120,
    timeout=7200,
    mode="reschedule",
    dag=dag,
)

merchant_reconcile = BashOperator(
    task_id="reconcile_merchant_qr_pos",
    bash_command=f"{SPARK_SUBMIT} {APPLICATION_PATH} --cob_dt {COB_DT} --merchant-eod",
    dag=dag,
)

# Settlement reconciliation compares the SFTP Bronze settlement feed against the
# batch transaction aggregate. It runs only after the settlement file is ingested.
wait_sftp_settlement = SqlSensor(
    task_id="wait_sftp_settlement_ingestion",
    conn_id=POSTGRES_ETL_CONN_ID,
    sql=upstream_success_sql("bronze_sftp_files_dag", COB_DT),
    poke_interval=120,
    timeout=7200,
    mode="reschedule",
    dag=dag,
)

reconcile_settlement = BashOperator(
    task_id="reconcile_merchant_settlement",
    bash_command=f"{SPARK_SUBMIT} {APPLICATION_PATH} --cob_dt {COB_DT} --merchant-settlement",
    dag=dag,
)

# ---------------------------------------------------------------------------
# Audit lifecycle tasks
# ---------------------------------------------------------------------------
audit_started = PythonOperator(
    task_id="audit_pipeline_running",
    python_callable=audit_run,
    op_kwargs={"status": "RUNNING"},
    dag=dag,
)
audit_completed = PythonOperator(
    task_id="audit_pipeline_success",
    python_callable=audit_run,
    op_kwargs={"status": "SUCCESS"},
    trigger_rule="all_success",
    dag=dag,
)
audit_failed = PythonOperator(
    task_id="audit_pipeline_failed",
    python_callable=audit_run,
    op_kwargs={"status": "FAILED"},
    trigger_rule="one_failed",
    dag=dag,
)

# ---------------------------------------------------------------------------
# Flag tasks
# ---------------------------------------------------------------------------
start = make_start_flag_task("start", DAG_ID, "ops", dag, cob_dt=COB_DT)
end = make_end_flag_task("end", DAG_ID, "ops", dag, cob_dt=COB_DT)

# ---------------------------------------------------------------------------
# Reconciliation task
# ---------------------------------------------------------------------------
reconcile = BashOperator(
    task_id="reconcile_streaming_vs_batch",
    bash_command=f"{SPARK_SUBMIT} {APPLICATION_PATH} --cob_dt {COB_DT}",
    dag=dag,
)

# ---------------------------------------------------------------------------
# Task Flow
# ---------------------------------------------------------------------------
(
    [wait_silver, wait_cdc_online_transaction]
    >> audit_started
    >> start
    >> [reconcile, merchant_reconcile]
    >> end
    >> audit_completed
)
[reconcile, merchant_reconcile, reconcile_settlement] >> audit_failed
wait_sftp_settlement >> reconcile_settlement >> end
