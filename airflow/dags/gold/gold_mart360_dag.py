"""
Gold layer DAG — 19 Gold job: 7 mart360 + 4 segmentation + 4 time_analytics + 4 risk.

Luồng thực thi:
  1. dag_start ghi cờ R
  2. Kiểm tra silver_all_dag đã hoàn thành
  3. Chạy 18 Gold job độc lập (Phase 1; max_active_tasks=1 nên chạy tuần tự)
  4. Chạy campaign_target (Phase 2 — depends on Phase 1)
  5. dag_end ghi cờ S
"""

from datetime import timedelta

from cob_dt import COB_DT, daily_start_date
from etl_flag import make_end_flag_task, make_start_flag_task, upstream_success_sql
from spark_batches import BATCHED, command, groups
from spark_resources import spark_task

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.task_group import TaskGroup

# ─── Constants ────────────────────────────────────────────────────────────────
DAG_ID = "gold_all_dag"
DATA_COB_DT = COB_DT  # xem airflow/plugins/cob_dt.py
POSTGRES_CONN_ID = "postgres-etl"
GOLD_BASE = "/opt/project/code_etl/gold"
GOLD_BASE_JOB = f"{GOLD_BASE}/base_job"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "start_date": daily_start_date(),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["data-eng-alerts@banking.local"],
    "sla": timedelta(hours=3),
}


# Phase 1: Independent Gold jobs (parallel-safe)
# (table_name, config_file)
PHASE1_JOBS = [
    # mart360
    ("mart_customer_360", "mart360/customer_360.yml"),
    ("customer_balance_summary", "mart360/customer_balance_summary.yml"),
    ("customer_transaction_summary", "mart360/customer_transaction_summary.yml"),
    ("customer_product_summary", "mart360/customer_product_summary.yml"),
    ("customer_card_summary", "mart360/customer_card_summary.yml"),
    ("customer_loan_summary", "mart360/customer_loan_summary.yml"),
    ("merchant_360", "mart360/merchant_360.yml"),
    # segments (independent)
    ("rfm_segment", "segmentation/rfm_segment.yml"),
    ("churn_prediction", "segmentation/churn_prediction.yml"),
    ("cross_sell_segment", "segmentation/cross_sell_segment.yml"),
    # time_analytics
    ("region_monthly_summary", "time_analytics/region_monthly_summary.yml"),
    ("branch_monthly_summary", "time_analytics/branch_monthly_summary.yml"),
    # merchant QR/POS (khoá new2)
    ("merchant_daily_summary", "time_analytics/merchant_daily_summary.yml"),
    ("merchant_ranking", "time_analytics/merchant_ranking.yml"),
    # risk
    ("loan_portfolio_risk", "risk/loan_portfolio_risk.yml"),
    ("fraud_risk_txn", "risk/fraud_risk_txn.yml"),
    ("aml_monitoring", "risk/aml_monitoring.yml"),
    ("loan_delinquency", "risk/loan_delinquency.yml"),
]

# Phase 2: Depends on Phase 1
PHASE2_JOBS = [
    ("campaign_target", "segmentation/campaign_target.yml"),
]


def _check_dag_flag_sql(upstream_dag_id: str) -> str:
    return upstream_success_sql(upstream_dag_id, DATA_COB_DT)


# ─── DAG ──────────────────────────────────────────────────────────────────────
dag = DAG(
    DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Gold layer — 6 mart360 + 4 segmentation + 1 time_analytics + 4 risk",
    schedule_interval="0 6 * * *",  # Daily at 6:00 AM (Production)
    catchup=False,
    # Một lượt mỗi lúc: hai lượt cùng cob_dt (unpause tạo lượt theo lịch + trigger tay)
    # cùng overwritePartitions / MERGE SCD2 một bảng (đo 2026-09-30).
    max_active_runs=1,
    max_active_tasks=2 if BATCHED else 1,
    tags=["gold", "all", "production"],
)

# ── 1. Cờ start ──────────────────────────────────────────────────────────────
dag_start = make_start_flag_task("dag_start", DAG_ID, "gold", dag, cob_dt=DATA_COB_DT)

# ── 2. Kiểm tra silver ──────────────────────────────────────────────────────
check_silver = SqlSensor(
    task_id="check_silver_all_dag",
    conn_id=POSTGRES_CONN_ID,
    sql=_check_dag_flag_sql("silver_all_dag"),
    poke_interval=30,
    timeout=1800,
    mode="reschedule",
    dag=dag,
)

# ── 3. Phase 1: Independent jobs ────────────────────────────────────────────
with TaskGroup("phase1_independent", dag=dag) as phase1_group:
    if BATCHED:
        for index, batch in enumerate(groups([(table, "gold_job.py", cfg) for table, cfg in PHASE1_JOBS])):
            BashOperator(
                task_id=f"batch_{index}",
                **spark_task("gold", command("gold", batch, DATA_COB_DT)),
                dag=dag,
            )
    else:
        for table_name, config_file in PHASE1_JOBS:
            app = f"{GOLD_BASE_JOB}/gold_job.py"
            cfg = f"{GOLD_BASE}/{config_file}"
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

# ── 4. Phase 2: campaign_target (depends on Phase 1) ───────────────────────
with TaskGroup("phase2_dependent", dag=dag) as phase2_group:
    if BATCHED:
        for index, batch in enumerate(groups([(table, "gold_job.py", cfg) for table, cfg in PHASE2_JOBS])):
            BashOperator(
                task_id=f"batch_{index}",
                **spark_task("gold", command("gold", batch, DATA_COB_DT)),
                dag=dag,
            )
    else:
        for table_name, config_file in PHASE2_JOBS:
            app = f"{GOLD_BASE_JOB}/gold_job.py"
            cfg = f"{GOLD_BASE}/{config_file}"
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

# ── 5. Cờ end ────────────────────────────────────────────────────────────────
dag_end = make_end_flag_task("dag_end", DAG_ID, "gold", dag, cob_dt=DATA_COB_DT)

# ── 6. Cờ GOLD_COMPLETE — contract cho downstream ────────────────────────────
# Hiện tại chỉ có MỘT Gold producer DAG chạy cả 19 job (mart360 + segmentation
# + time_analytics), nên về mặt kỹ thuật downstream có thể sensor thẳng
# `gold_mart360_dag`. Nhưng làm vậy trói downstream vào TÊN DAG:
# nếu sau này Gold tách thành nhiều producer, mọi consumer phải sửa theo.
#
# `GOLD_COMPLETE` là contract ở mức dữ liệu, không phải mức DAG:
#     "toàn bộ Gold của cob_dt=D đã hoàn tất"
# Khi Gold tách DAG, chỉ producer cuối cùng ghi cờ này; consumer không đổi.
#
# Cờ nằm SAU phase2 nên chỉ được ghi khi cả 19 Gold job đã thành công.
GOLD_COMPLETE_FLAG = "GOLD_COMPLETE"
gold_complete = make_end_flag_task("gold_complete", GOLD_COMPLETE_FLAG, "gold", dag, cob_dt=DATA_COB_DT)
# Chạy lại một cob_dt: R đầu lượt che GOLD_COMPLETE cũ, để dbt không publish từ Gold
# đang ghi dở (upstream_success_sql đọc dòng cờ mới nhất).
gold_complete_reset = make_start_flag_task("gold_complete_reset", GOLD_COMPLETE_FLAG, "gold", dag, cob_dt=DATA_COB_DT)

# ─── Dependencies ─────────────────────────────────────────────────────────────
dag_start >> gold_complete_reset >> check_silver >> phase1_group >> phase2_group >> dag_end >> gold_complete
