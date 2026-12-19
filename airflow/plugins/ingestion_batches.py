"""Airflow opt-in for batched PostgreSQL ingestion and local Serving execution."""

import os

IO_BATCHED = os.getenv("BANK_IO_BATCHED") == "1"


def ingestion_command(domain, jdbc, day, backfill):
    if domain not in {"core_banking", "card_crm", "digital_banking"}:
        raise ValueError("Unknown JDBC domain")
    return (
        "/usr/bin/docker exec -e DB_PASSWORD banking-spark-worker-1 "
        "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client "
        "--conf spark.driver.memory=768m --conf spark.executor.memory=1g "
        "--conf spark.cores.max=2 --conf spark.executor.cores=2 "
        "--conf spark.sql.shuffle.partitions=32 --conf spark.sql.adaptive.coalescePartitions.enabled=true "
        f"/opt/project/code_etl/bronze/base_job/jdbc_batch.py --domain {domain} "
        f"--cob_dt {day} --jdbc_url '{jdbc['jdbc_url']}' --db_user '{jdbc['db_user']}' {backfill}"
    )


LOCAL_SERVING = (
    "/usr/bin/docker exec banking-spark-worker-1 "
    "/opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 3g "
    "--conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=5 "
    "--conf spark.sql.shuffle.partitions=32 --conf spark.sql.defaultCatalog=spark_catalog "
    "--conf spark.sql.adaptive.coalescePartitions.enabled=true"
)
