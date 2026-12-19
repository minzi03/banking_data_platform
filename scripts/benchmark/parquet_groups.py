"""Compare physical row groups with identical cached file boundaries in an isolated clone."""

import os
import sys
from contextlib import contextmanager
from pathlib import Path

PROPERTY = "write.parquet.row-group-size-bytes"
MIB = 1024**2


@contextmanager
def group_size(spark, table, size):
    """Only change the lab table for one write, including when the write fails."""
    props = dict(spark.sql(f"SHOW TBLPROPERTIES {table}").collect())
    original = props.get(PROPERTY)
    if original is not None and not original.isdecimal():
        raise ValueError("Invalid original row group size")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{PROPERTY}'='{int(size)}')")
    try:
        yield
    finally:
        if original is None:
            spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ('{PROPERTY}')")
        else:
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{PROPERTY}'='{original}')")


def check_files(before, after):
    if len(before) != 2 or [f[0] for f in before] != [f[0] for f in after]:
        raise ValueError("Different file boundaries")
    if not all(a[1] > b[1] > 0 for b, a in zip(before, after, strict=True)):
        raise ValueError("Expected more physical row groups in each file")


def measure(spark, table, day, frame, snapshot):
    results = []
    for mb in (128, 16):
        with group_size(spark, table, mb * MIB):
            (
                frame.writeTo(table)
                .option("distribution-mode", "none")
                .option("use-table-distribution-and-ordering", "false")
                .option("target-file-size-bytes", str(256 * MIB))
                .overwritePartitions()
            )
            current = snapshot(spark, table)
            files = spark.sql(f"""SELECT record_count, size(split_offsets), file_size_in_bytes
                FROM {table}.files WHERE partition.cob_dt=DATE '{day}' AND content=0
                ORDER BY record_count""").collect()
            stats = [tuple(row) for row in files]
            print("FILES", table, mb, stats, flush=True)
            results.append((current, stats))
    check_files(results[0][1], results[1][1])
    return results[0][0], results[1][0]


def main():
    from pyspark import StorageLevel

    sys.path.insert(0, "/opt/project")
    from scripts.benchmark.customer_layout import DAY, TABLES, guard, snapshot

    cg = Path("/sys/fs/cgroup")
    guard(
        os.environ.get("BANK_CUSTOMER_LAYOUT_LAB", ""),
        int((cg / "memory.max").read_text()),
        int((cg / "memory.swap.max").read_text()),
    )
    sys.path.insert(0, "/opt/project/code_etl/gold/base_job")
    import gold_job as gold

    spark = gold.get_spark_session("risk-parquet-groups")
    try:
        for name, n in (
            ("fact_txn_account", 12084000),
            ("fact_card_txn", 6042000),
            ("fact_online_transaction", 5035000),
        ):
            count = spark.sql(f"SELECT count(*) FROM lakehouse.silver.{name} WHERE cob_dt<=DATE '{DAY}'").first()[0]
            if count != n:
                raise ValueError("Unexpected fixture")
            print(name, count, flush=True)
        for name in TABLES:
            table = "lakehouse.gold." + name
            keys = gold.ZORDER_COLUMNS[name]
            frame = (
                spark.read.option("snapshot-id", str(snapshot(spark, table)))
                .table(table)
                .where(f"cob_dt=DATE '{DAY}'")
                .repartitionByRange(2, *keys)
                .sortWithinPartitions(*keys)
                .persist(StorageLevel.DISK_ONLY)
            )
            try:
                if frame.count() != 12084000:
                    raise ValueError("Unexpected Gold slice")
                before, after = measure(spark, table, DAY, frame, snapshot)
                print("PAIR", name, before, after, flush=True)
            finally:
                frame.unpersist(blocking=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
