"""
Silver layer DAG — tổng hợp 18 bảng silver (12 dims + 6 facts).

Luồng thực thi:
  1. dag_start ghi cờ R
  2. Kiểm tra 3 bronze DAGs đã hoàn thành (theo dag_id)
  3. Chạy song song 12 dim jobs (SCD1 + SCD2)
  4. Sau khi dims xong, chạy song song 6 fact jobs
  5. dag_end ghi cờ S
"""

from datetime import timedelta
from pathlib import Path

import yaml
from cob_dt import BACKFILL_FROM_ARG, COB_DT, daily_start_date
from etl_flag import make_end_flag_task, make_start_flag_task, upstream_success_sql
from spark_batches import BATCHED, command, groups
from spark_resources import spark_task

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.task_group import TaskGroup

# ─── Constants ────────────────────────────────────────────────────────────────
DAG_ID = "silver_all_dag"
DATA_COB_DT = COB_DT  # xem airflow/plugins/cob_dt.py
POSTGRES_CONN_ID = "postgres-etl"
SILVER_BASE = "/opt/project/code_etl/silver"
SILVER_BASE_JOB = f"{SILVER_BASE}/base_job"
# Đọc config lúc parse theo đường dẫn repo (trong container cũng là /opt/project).
LOCAL_SILVER = Path(__file__).resolve().parents[3] / "code_etl" / "silver"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "start_date": daily_start_date(),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["data-eng-alerts@banking.local"],
    "sla": timedelta(hours=3),
}


# (table_name, job_script, config_file)
DIM_JOBS = [
    ("dim_branch", "scd_type2.py", "dims/dim_branch.yml"),
    ("dim_product", "scd_type2.py", "dims/dim_product.yml"),
    ("dim_card", "scd_type1.py", "dims/dim_card.yml"),
    ("dim_employee", "scd_type1.py", "dims/dim_employee.yml"),
    ("dim_device", "scd_type1.py", "dims/dim_device.yml"),
    ("dim_location", "scd_type1.py", "dims/dim_location.yml"),
    ("dim_customer", "scd_type2.py", "dims/dim_customer.yml"),
    ("dim_account", "scd_type2.py", "dims/dim_account.yml"),
    ("dim_merchant", "scd_type2.py", "dims/dim_merchant.yml"),
    ("dim_store", "scd_type2.py", "dims/dim_store.yml"),
    ("dim_deposit", "scd_type1.py", "dims/dim_deposit.yml"),
    ("dim_loan", "scd_type1.py", "dims/dim_loan.yml"),
]

# (table_name, job_script, config_file)
FACT_JOBS = [
    ("fact_txn_account", "fact_txn.py", "facts/fact_txn_account.yml"),
    ("fact_card_txn", "fact_txn.py", "facts/fact_card_txn.yml"),
    ("fact_crm_interaction", "fact_txn.py", "facts/fact_crm_interaction.yml"),
    ("fact_online_transaction", "fact_txn.py", "facts/fact_online_transaction.yml"),
    ("fact_support_ticket", "fact_txn.py", "facts/fact_support_ticket.yml"),
    ("fact_loan_payment", "fact_txn.py", "facts/fact_loan_payment.yml"),
]

# Bronze DAG IDs cần check
BRONZE_DAG_IDS = [
    "bronze_core_banking_dag",
    "bronze_card_crm_dag",
    "bronze_digital_banking_dag",
]


def _check_dag_flag_sql(upstream_dag_id: str) -> str:
    return upstream_success_sql(upstream_dag_id, DATA_COB_DT)


# ─── DAG ──────────────────────────────────────────────────────────────────────
dag = DAG(
    DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Silver layer — 10 dims + 6 facts",
    schedule_interval="0 4 * * *",  # Daily at 4:00 AM (Production)
    catchup=False,
    # Một lượt mỗi lúc: hai lượt cùng cob_dt (unpause tạo lượt theo lịch + trigger tay)
    # cùng overwritePartitions / MERGE SCD2 một bảng (đo 2026-09-30).
    max_active_runs=1,
    max_active_tasks=2 if BATCHED else 1,
    tags=["silver", "all", "production"],
)

# ── 1. Cờ start ──────────────────────────────────────────────────────────────
dag_start = make_start_flag_task("dag_start", DAG_ID, "silver", dag, cob_dt=DATA_COB_DT)

# ── 2. Kiểm tra bronze DAGs ──────────────────────────────────────────────────
with TaskGroup("check_bronze", dag=dag) as check_bronze:
    for upstream_dag_id in BRONZE_DAG_IDS:
        SqlSensor(
            task_id=f"check_{upstream_dag_id}",
            conn_id=POSTGRES_CONN_ID,
            sql=_check_dag_flag_sql(upstream_dag_id),
            poke_interval=30,
            timeout=1800,
            mode="reschedule",
            dag=dag,
        )

# ── 3. Dim jobs ──────────────────────────────────────────────────────────────
with TaskGroup("dims", dag=dag) as dims_group:
    if BATCHED:
        for index, batch in enumerate(groups(DIM_JOBS)):
            BashOperator(
                task_id=f"batch_{index}",
                **spark_task("silver", command("silver", batch, DATA_COB_DT)),
                dag=dag,
            )
    else:
        for table_name, script, config_file in DIM_JOBS:
            app = f"{SILVER_BASE_JOB}/{script}"
            cfg = f"{SILVER_BASE}/{config_file}"
            cmd = (
                f"/usr/bin/docker exec banking-spark-worker-1 "
                f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client "
                f"--conf spark.driver.memory=512m "
                f"--conf spark.executor.memory=768m "
                f"--conf spark.executor.cores=1 "
                f"{app} --config {cfg} --cob_dt {DATA_COB_DT}"
            )
            BashOperator(
                task_id=f"run_{table_name}",
                bash_command=cmd,
                dag=dag,
            )

# ── 4. Fact jobs ─────────────────────────────────────────────────────────────
with TaskGroup("facts", dag=dag) as facts_group:
    if BATCHED:
        for index, batch in enumerate(groups(FACT_JOBS)):
            BashOperator(
                task_id=f"batch_{index}",
                **spark_task("silver", command("silver", batch, DATA_COB_DT, BACKFILL_FROM_ARG)),
                dag=dag,
            )
    else:
        for table_name, script, config_file in FACT_JOBS:
            app = f"{SILVER_BASE_JOB}/{script}"
            cfg = f"{SILVER_BASE}/{config_file}"
            cmd = (
                f"/usr/bin/docker exec banking-spark-worker-1 "
                f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client "
                f"--conf spark.driver.memory=512m "
                f"--conf spark.executor.memory=768m "
                f"--conf spark.executor.cores=1 "
                f"{app} --config {cfg} --cob_dt {DATA_COB_DT}"
            )
            # ADR-0018: fact incremental nhận conf backfill_from ở lần nạp đầu.
            local = yaml.safe_load((LOCAL_SILVER / config_file).read_text(encoding="utf-8"))
            if (local.get("job") or {}).get("incremental"):
                cmd += f" {BACKFILL_FROM_ARG}"
            BashOperator(
                task_id=f"run_{table_name}",
                bash_command=cmd,
                dag=dag,
            )

# ── 5. Cờ end ────────────────────────────────────────────────────────────────
dag_end = make_end_flag_task("dag_end", DAG_ID, "silver", dag, cob_dt=DATA_COB_DT)

# ─── Dependencies ─────────────────────────────────────────────────────────────
dag_start >> check_bronze >> dims_group >> facts_group >> dag_end
