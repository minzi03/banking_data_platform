"""Opt-in task grouping. Never group across a DAG dependency barrier."""

import os
import shlex

BATCHED = os.getenv("BANK_ETL_BATCHED") == "1"


def groups(jobs):
    # Interleave long and short jobs while bounding concurrent drivers to two.
    return [jobs[i::2] for i in range(min(2, len(jobs)))]


def command(layer, jobs, day, backfill=""):
    items = [script.removesuffix(".py") + ":" + path for _, script, path in jobs]
    options = {
        "spark.driver.memory": "1g",
        "spark.executor.memory": "1g",
        "spark.executor.cores": "2",
        "spark.cores.max": "2",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "32m",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "64m",
        "spark.sql.shuffle.partitions": "32",
        "spark.sql.autoBroadcastJoinThreshold": "10m",
    }
    args = [
        "/usr/bin/docker",
        "exec",
        "banking-spark-worker-1",
        "/opt/spark/bin/spark-submit",
        "--master",
        "spark://spark-master:7077",
        "--deploy-mode",
        "client",
    ]
    for key, value in options.items():
        args.extend(["--conf", key + "=" + value])
    args.extend(["/opt/project/code_etl/shared/spark/batch_jobs.py", "--layer", layer, "--jobs", *items])
    return shlex.join(args) + " --cob_dt " + day + " " + backfill
