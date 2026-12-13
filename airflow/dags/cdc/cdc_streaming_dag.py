"""
Airflow DAG: CDC Streaming Pipeline

Starts Spark Structured Streaming jobs to consume CDC events from Kafka
and write to Iceberg Bronze tables.

Note: Streaming jobs run continuously. This DAG starts them and they
keep running until manually stopped or the cluster is restarted.

Schedule: Manual trigger only
"""

from datetime import datetime
from pathlib import Path

import yaml

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

CONFIG_DIR = "/opt/project/code_etl/cdc/config"
SPARK_APP = "/opt/project/code_etl/cdc/base_job/cdc_streaming.py"


def load_cdc_configs():
    """Load all CDC YAML configs and return list of (table_name, config) tuples."""
    configs = []
    config_dir = Path(CONFIG_DIR)
    for config_file in sorted(config_dir.glob("cdc_*.yml")):
        with open(config_file) as f:
            config = yaml.safe_load(f)
        table_name = config_file.stem.replace("cdc_", "")
        configs.append((table_name, config))
    return configs


# Load configs at DAG parse time
CDC_CONFIGS = load_cdc_configs()

# A stopped or restarting managed container still owns these checkpoints.
# Do not let a manual trigger race it, even if the DAG was unpaused.
CHECK_UNMANAGED = (
    'managed=$(/usr/bin/docker ps -aq --filter "name=^/banking-cdc-runtime$") || exit 1; '
    'if [ -n "$managed" ]; then echo "Use the cdc-runtime Compose service instead"; exit 1; fi; '
)


with DAG(
    dag_id="cdc_streaming_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["cdc", "streaming"],
    doc_md="""
    ## CDC Streaming Pipeline

    Starts Spark Structured Streaming jobs to consume CDC events from Kafka.

    **Important:** Streaming jobs run continuously once started.
    - To stop a streaming job, kill the Spark application via Spark Master UI
    - After a cluster restart, trigger this DAG to resume from checkpoints.

    ### Streaming Jobs:
    - core_account (30s trigger)
    - core_customer (30s trigger)
    - core_transaction (30s trigger)
    - card_account (30s trigger)
    - card_transaction (30s trigger)
    - online_transaction (30s trigger)
    - qr_payment (10s trigger) — sự kiện QR từ `scripts/qr_payment_producer.py`,
      không qua Debezium; producer phát đúng envelope nên dùng chung job này.
    """,
) as dag:
    # Start marker
    start = EmptyOperator(task_id="start")

    # Create streaming tasks for each CDC config
    streaming_tasks = []
    for table_name, config in CDC_CONFIGS:
        kafka_topic = config["kafka"]["topic"]
        target_table = f"{config['target']['catalog']}.{config['target']['schema']}.{config['target']['table']}"
        checkpoint = config["kafka"]["checkpoint_location"]
        trigger_interval = config["kafka"].get("trigger_interval", "30 seconds")

        # Streaming job chạy nền (docker exec -d) để không giữ worker slot của Airflow.
        cmd = (
            # Start detached, then fail the Airflow task unless the worker
            # actually retains the submit process. `docker exec -d` returns
            # success even when spark-submit exits immediately, which used to
            # mark all six tasks successful while Spark had zero active apps.
            CHECK_UNMANAGED + f"/usr/bin/docker exec -d banking-spark-worker-1 "
            f"/opt/spark/bin/spark-submit "
            f"--master spark://spark-master:7077 "
            f"--deploy-mode client "
            f"--name cdc_{table_name} "
            # One executor per streaming query keeps the local single-worker
            # deployment from reserving all six executors per app (the default
            # spark.executor.instances in spark-defaults.conf). Without this,
            # six CDC queries compete for the worker's six cores and leave
            # some applications permanently WAITING.
            # Standalone cấp core theo spark.cores.max (spark-defaults: 6), không theo
            # executor.instances: thiếu dòng này một query lấy 6 core, query thứ hai 2,
            # 4 query còn lại + consolidation WAITING mãi (đo trên stack 2026-09-30).
            f"--conf spark.cores.max=1 "
            f"--num-executors 1 "
            f"--conf spark.executor.instances=1 "
            f"--conf spark.dynamicAllocation.enabled=false "
            f"--conf spark.driver.memory=512m "
            f"--conf spark.executor.memory=512m "
            f"--conf spark.executor.cores=1 "
            f"--conf spark.sql.streaming.checkpointLocation={checkpoint} "
            f"--conf spark.sql.shuffle.partitions=4 "
            f"{SPARK_APP} "
            f"--config {CONFIG_DIR}/cdc_{table_name}.yml "
            f"--progress-dir /var/run/cdc-progress/{table_name} "
            f"--kafka_bootstrap kafka:9092; "
            f"sleep 5; "
            f"docker exec banking-spark-worker-1 pgrep -af 'cdc_{table_name}' >/dev/null "
        )

        task = BashOperator(
            task_id=f"stream_{table_name}",
            bash_command=cmd,
            doc_md=f"Streaming job for {kafka_topic} → {target_table}",
        )
        streaming_tasks.append(task)

    # End marker
    end = EmptyOperator(task_id="end")

    # Dependencies
    start >> streaming_tasks >> end


# =============================================================================
# Helper DAG: Stop all streaming jobs
# =============================================================================

with DAG(
    dag_id="cdc_streaming_stop_all",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["cdc", "streaming", "admin"],
    doc_md="Stop all CDC streaming jobs",
) as stop_dag:
    # Chỉ dừng driver của các query CDC (spark-submit --name cdc_<table>) bằng
    # SIGTERM; master tự thu hồi executor khi driver thoát. Bản cũ gọi
    # `stop-slave.sh` (tắt luôn Spark worker), và dấu `#` nằm giữa chuỗi bash một
    # dòng biến phần pkill / REST kill phía sau thành comment.
    stop_all = BashOperator(
        task_id="stop_all_streaming",
        bash_command=(
            CHECK_UNMANAGED + "/usr/bin/docker exec banking-spark-worker-1 "
            "pkill -TERM -f 'org.apache.spark.deploy.SparkSubmit.*--name cdc_'; "
            "rc=$?; "
            'if [ "$rc" -eq 0 ]; then echo "SIGTERM sent to CDC streaming drivers"; '
            'elif [ "$rc" -eq 1 ]; then echo "No CDC streaming driver running"; '
            'else echo "pkill failed (exit $rc)"; exit "$rc"; fi'
        ),
    )
