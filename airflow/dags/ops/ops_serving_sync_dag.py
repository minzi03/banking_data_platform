"""
Ops DAG — Serving Sync (Iceberg serving → PostgreSQL real-time serving).

Context: ADR-0019. Tầng serving ghi vào Iceberg (`lakehouse.serving.*`) và đọc
qua Trino — đúng cho analytics lịch sử. Nghiệp vụ Merchant QR/POS cần thêm một
backend PostgreSQL cho point-lookup độ trễ thấp (app/dashboard real-time).

DAG này đồng bộ các bảng serving từ Iceberg sang PostgreSQL bằng COPY và MERGE theo snapshot Iceberg. Chạy sau khi tầng serving đã được build.
"""

from datetime import date, timedelta

import pendulum
from cob_dt import COB_DT, cob_dt_from_context, daily_start_date
from etl_flag import make_end_flag_task, make_start_flag_task, upstream_success_sql
from ingestion_batches import IO_BATCHED, LOCAL_SERVING
from pipeline_run_audit import PipelineRun, insert_run
from spark_resources import spark_task

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook

DAG_ID = "ops_serving_sync_dag"
APPLICATION_PATH = "/opt/project/code_etl/serving/sync_postgres.py"
POSTGRES_ETL_CONN_ID = "postgres-etl"


def audit_run(status: str, **context) -> None:
    """Persist serving-sync lifecycle without logging row payloads."""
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
    "start_date": daily_start_date(),
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# spark-submit chạy TRONG spark-worker-1: image Airflow chỉ có pyspark wheel,
# không có Iceberg runtime jar → submit từ scheduler chết với "Cannot find
# catalog plugin class for catalog 'lakehouse'".
SPARK_SUBMIT = (
    "/usr/bin/docker exec banking-spark-worker-1 "
    "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client "
    "--conf spark.driver.memory=512m "
    "--conf spark.executor.memory=768m "
    "--conf spark.executor.cores=1"
)

if IO_BATCHED:
    SPARK_SUBMIT = LOCAL_SERVING

dag = DAG(
    DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Sync Iceberg serving to PostgreSQL for low-latency app access",
    schedule_interval="0 23 * * *",  # Daily at 23:00 (after serving build)
    catchup=False,
    max_active_runs=1,  # ghi bảng: hai lượt cùng cob_dt tranh nhau
    max_active_tasks=1,
    tags=["ops", "serving", "adr-0019", "production"],
)

# ---------------------------------------------------------------------------
# Sensor — wait for the serving layer to be built (dbt serving run)
# ---------------------------------------------------------------------------
wait_serving = SqlSensor(
    task_id="wait_dbt_serving_publish",
    conn_id=POSTGRES_ETL_CONN_ID,
    sql=upstream_success_sql("SERVING_COMPLETE", COB_DT),
    poke_interval=120,
    timeout=7200,
    mode="reschedule",
    dag=dag,
)

# ---------------------------------------------------------------------------
# Flag and audit lifecycle tasks
# ---------------------------------------------------------------------------
start = make_start_flag_task("start", DAG_ID, "ops", dag, cob_dt=COB_DT)
end = make_end_flag_task("end", DAG_ID, "ops", dag, cob_dt=COB_DT)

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
# Sync task
# ---------------------------------------------------------------------------
sync_serving = BashOperator(
    task_id="sync_serving_to_postgres",
    retries=1 if IO_BATCHED else 0,
    retry_delay=timedelta(seconds=30),
    **spark_task(
        "serving",
        (
            f"{SPARK_SUBMIT} {APPLICATION_PATH} --cob_dt {COB_DT} --workers 2 "
            "{{ '--full' if dag_run and dag_run.conf.get('full_sync') is true else '' }}"
        ),
    ),
    dag=dag,
)

# ---------------------------------------------------------------------------
# CDC readiness is a separate dependency from publication. A successful COPY
# alone must not mark the end-of-day reconciliation as successful.
wait_cdc = SqlSensor(
    task_id="wait_cdc_for_reconciliation",
    conn_id=POSTGRES_ETL_CONN_ID,
    sql=upstream_success_sql("cdc_consolidation_pipeline", COB_DT),
    poke_interval=120,
    timeout=7200,
    mode="reschedule",
    dag=dag,
)

reconcile_published = BashOperator(
    task_id="reconcile_published_data",
    **spark_task(
        "serving",
        (
            f"{SPARK_SUBMIT} --conf spark.sql.shuffle.partitions={32 if IO_BATCHED else 96} "
            "--conf spark.sql.adaptive.coalescePartitions.enabled=true "
            "--conf spark.sql.defaultCatalog=spark_catalog "
            '/opt/project/code_etl/shared/ops/e2e_reconciliation.py --cob_dt "$REPORT_DAY" '
            "{{ '' if dag_run and dag_run.conf.get('full_reconciliation') is true else '--incremental' }}"
        ),
    ),
    env={"REPORT_DAY": COB_DT},
    append_env=True,
    execution_timeout=timedelta(hours=3),
    dag=dag,
)

# Task Flow
wait_serving >> audit_started >> start >> sync_serving >> wait_cdc >> reconcile_published >> end >> audit_completed
[sync_serving, wait_cdc, reconcile_published] >> audit_failed
