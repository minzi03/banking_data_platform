"""Build matched risk-first and customer-range snapshots on an offline stress clone only."""

import os
import re
import sys
from pathlib import Path

DAY = "2026-12-18"
TABLES = ("aml_monitoring", "fraud_risk_txn")


def guard(project, memory, swap):
    if not re.fullmatch(r"bankdrair[0-9]+", project) or memory != 6144 * 1024**2 or swap != 0:
        raise ValueError("Expected a dedicated 6 GiB clone without swap")


def write_ranges(frame, target, risk_key):
    """Keep complete customer groups together, then sort on risk inside each range."""
    (
        frame.repartitionByRange(2, "customer_id")
        .sortWithinPartitions(risk_key, "customer_id")
        .writeTo(target)
        .option("distribution-mode", "none")
        .option("use-table-distribution-and-ordering", "false")
        .option("target-file-size-bytes", str(256 * 1024 * 1024))
        .option("write.parquet.row-group-size-bytes", str(16 * 1024 * 1024))
        .overwritePartitions()
    )


def snapshot(spark, table):
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0]


def build(spark, gold):
    from pyspark import StorageLevel

    for name, n in (("fact_txn_account", 12084000), ("fact_card_txn", 6042000), ("fact_online_transaction", 5035000)):
        count = spark.sql(f"SELECT count(*) FROM lakehouse.silver.{name} WHERE cob_dt<=DATE '{DAY}'").first()[0]
        if count != n:
            raise ValueError("Unexpected stress source: " + name)
        print(name, count, flush=True)
    for name in TABLES:
        table = "lakehouse.gold." + name
        initial = snapshot(spark, table)
        df = (
            spark.read.option("snapshot-id", str(initial))
            .table(table)
            .where(f"cob_dt=DATE '{DAY}'")
            .persist(StorageLevel.DISK_ONLY)
        )
        try:
            if df.count() != 12084000:
                raise ValueError("Unexpected Gold slice: " + name)
            gold.clustered_write(df, table, 2)
            before = snapshot(spark, table)
            write_ranges(df, table, gold.ZORDER_COLUMNS[name][0])
            after = snapshot(spark, table)
            if len({initial, before, after}) != 3:
                raise ValueError("Expected distinct snapshots")
            print("PAIR", name, before, after, flush=True)
        finally:
            df.unpersist(blocking=True)


def worker():
    cg = Path("/sys/fs/cgroup")
    guard(
        os.environ.get("BANK_CUSTOMER_LAYOUT_LAB", ""),
        int((cg / "memory.max").read_text()),
        int((cg / "memory.swap.max").read_text()),
    )
    sys.path.insert(0, "/opt/project/code_etl/gold/base_job")
    import gold_job as gold

    spark = gold.get_spark_session("risk-customer-layout")
    try:
        build(spark, gold)
    finally:
        spark.stop()


def setup(project):
    from scripts.benchmark.io_performance import DATA, OWNER
    from scripts.disaster_recovery import docker, inventory
    from scripts.dr_stack import start

    limit = 6144 * 1024**2
    guard(project, limit, 0)
    if inventory(project):
        raise ValueError("Expected a fresh project without containers")
    for suffix in (*DATA, "spark-data", "iceberg-inventory"):
        label = docker("volume", "inspect", "-f", '{{index .Labels "' + OWNER + '"}}', project + "_" + suffix)
        if label != project:
            raise ValueError("Not an owned stress clone")

    def configure(cfg):
        service = cfg["services"]["spark-worker-1"]
        service.update(mem_limit=limit, memswap_limit=limit)
        service["environment"]["BANK_CUSTOMER_LAYOUT_LAB"] = project
        cfg["services"]["postgres"]["mem_limit"] = 1600 * 1024**2

    start(
        project, ["postgres", "minio", "spark-master", "iceberg-rest", "spark-worker-1", "trino"], configure=configure
    )


if __name__ == "__main__":
    if len(sys.argv) == 2:
        setup(sys.argv[1])
    elif len(sys.argv) == 1:
        worker()
    else:
        raise SystemExit("Expected a clone name on host or no arguments in the lab worker")
