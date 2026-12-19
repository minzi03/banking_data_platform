"""Opt-in memory budget for a shared single-host Spark worker."""

import os
import shlex

COMPACT = os.getenv("BANK_SPARK_COMPACT") == "1"
POOL = "bank_spark_batch"
# One local Spark JVM replaces a separate client and executor per application.
# Slots are shared by all Bronze, Silver, Gold and Serving DAGs.
BUDGETS = {
    "jdbc": (1, 2, 1152),
    "sftp": (1, 2, 768),
    "silver": (1, 2, 1536),
    "gold": (1, 2, 1536),
    "serving": (2, 4, 2304),
}


def spark_task(kind, command):
    """Keep the original template intact unless both grouped DAG paths are active."""
    if not COMPACT:
        return {"bash_command": command}
    if not all(os.getenv(name) == "1" for name in ("BANK_ETL_BATCHED", "BANK_IO_BATCHED")):
        raise ValueError("Compact mode requires both BANK_ETL_BATCHED and BANK_IO_BATCHED")
    slots, cores, heap = BUDGETS[kind]
    # Split before any Jinja arguments. Keep the original docker exec -e flags
    # and SQL settings, replacing only the deployment and JVM sizing options.
    prefix, submit, args = command.partition("/opt/spark/bin/spark-submit ")
    options, sep, application = args.partition(" /opt/project/code_etl/")
    if not submit or not sep or not prefix.startswith("/usr/bin/docker exec "):
        raise ValueError("Expected a worker spark-submit template")
    params = shlex.split(options)
    sql = []
    if len(params) % 2:
        raise ValueError("Incomplete spark-submit option")
    for flag, value in zip(params[::2], params[1::2], strict=True):
        if flag == "--conf" and value.startswith("spark.sql."):
            sql.extend([flag, value])
        elif flag in ("--master", "--deploy-mode", "--driver-memory"):
            continue
        elif flag != "--conf" or value.partition("=")[0] not in {
            "spark.driver.memory",
            "spark.executor.memory",
            "spark.executor.cores",
            "spark.cores.max",
            "spark.driver.extraJavaOptions",
        }:
            raise ValueError("Unexpected spark-submit option " + flag)
    overrides = {}
    if kind == "gold" and os.getenv("BANK_SPARK_GOLD_TUNED") == "1":
        overrides = {
            "spark.sql.shuffle.partitions": "64",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": "16m",
            "spark.banking.goldClusteredWrite": "true",
        }
        if os.getenv("BANK_SPARK_GOLD_SUMMARIES") == "1":
            overrides["spark.banking.goldSummaryCache"] = "true"
    if kind == "serving" and os.getenv("BANK_SPARK_SERVING_TUNED") == "1":
        # Serving has both pool slots to itself. Leave room for Python, the
        # worker daemon, direct buffers and the page cache under the 6 GiB cap.
        heap = 3328
        overrides = {
            "spark.sql.shuffle.partitions": "96",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": "16m",
            "spark.banking.mirrorPartitions": "96",
        }
    if overrides:
        sql = [arg for value in sql[1::2] if value.partition("=")[0] not in overrides for arg in ("--conf", value)]
        for key, setting in overrides.items():
            sql.extend(["--conf", f"{key}={setting}"])
    flags = [
        "--master",
        f"local[{cores}]",
        "--driver-memory",
        f"{heap}m",
        "--conf",
        f"spark.driver.extraJavaOptions=-XX:ActiveProcessorCount={cores + 1}",
        "--conf",
        "spark.ui.enabled=false",
        "--conf",
        "spark.sql.defaultCatalog=spark_catalog",
        *sql,
    ]
    return dict(pool=POOL, pool_slots=slots, bash_command=prefix + submit + shlex.join(flags) + sep + application)
