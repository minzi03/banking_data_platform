"""Verify every changed Iceberg table against retained snapshots on a quiet lab."""

import argparse
import json
import re
from pathlib import Path


def inventory(path):
    return {row["table"]: row for row in json.loads(path.read_text(encoding="utf8"))["tables"]}


def fingerprints(spark, table, version):
    if not re.fullmatch(r"lakehouse\.(bronze|silver|gold|serving)\.[a-zA-Z0-9_]+", table):
        raise ValueError(f"Invalid table {table}")
    if type(version) is not int or version <= 0:
        raise ValueError(f"Invalid snapshot for {table}")
    return tuple(
        spark.sql(
            f"SELECT count(*), sum(cast(xxhash64(*) as decimal(38,0))) FROM {table} VERSION AS OF {version}"
        ).first()
    )


def verify(spark, before, after):
    if not before or before.keys() != after.keys():
        raise ValueError("The inventory table sets must match and be nonempty")
    checked = 0
    for table, old in before.items():
        new = after[table]
        if old.get("snapshot_id") == new.get("snapshot_id"):
            continue
        if fingerprints(spark, table, old.get("snapshot_id")) != fingerprints(spark, table, new.get("snapshot_id")):
            raise ValueError(f"Row count or checksum changed in {table}")
        checked += 1
    print(f"Verified {checked} changed snapshots across {len(before)} tables")
    return checked


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("VerifyMaintenance").getOrCreate()
    try:
        verify(spark, inventory(args.before), inventory(args.after))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
