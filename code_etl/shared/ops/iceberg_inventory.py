"""Inventory Iceberg physical tables in the four data layers via Spark's catalog."""

import json
import re
import time
from pathlib import Path

LAYERS = ("bronze", "silver", "gold", "serving")
SMALL = 32 * 1024**2


def table_names(spark):
    for layer in LAYERS:
        for row in spark.sql(f"SHOW TABLES IN lakehouse.{layer}").collect():
            if not row.isTemporary and re.fullmatch("[a-zA-Z0-9_]+", row.tableName):
                yield f"lakehouse.{layer}.{row.tableName}"


def profile(spark, name):
    jvm = spark.sparkContext._jvm
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    snapshot = table.currentSnapshot()
    result = dict(
        table=name,
        snapshots=sum(1 for _ in table.snapshots()),
        manifests=0,
        data_files=0,
        small_files=0,
        delete_files=0,
        bytes=0,
        partitions=0,
        max_files_per_partition=0,
        max_partition_bytes=0,
        record_count=0,
        candidates=0,
    )
    if not snapshot:
        return result
    result["manifests"] = snapshot.allManifests(table.io()).size()
    result["snapshot_id"] = snapshot.snapshotId()
    result["spec"] = str(table.spec())
    # The REST catalog exposes files as a metadata table including delete files.
    files = spark.table(name + ".files")
    group = "partition" if "partition" in files.columns else "spec_id"
    parts = files.groupBy(group).agg(*_aggregates()).collect()
    result["partitions"] = len(parts)
    for part in parts:
        for field in ("data_files", "small_files", "delete_files", "bytes", "record_count"):
            result[field] += part[field]
        result["max_files_per_partition"] = max(result["max_files_per_partition"], part.data_files)
        result["max_partition_bytes"] = max(result["max_partition_bytes"], part.bytes)
        if part.small_files >= 2:
            result["candidates"] += part.small_files
    return result


def _aggregates():
    from pyspark.sql.functions import expr

    return [
        expr(sql)
        for sql in (
            "count_if(content=0) as data_files",
            f"count_if(content=0 and file_size_in_bytes<{SMALL}) as small_files",
            "count_if(content<>0) as delete_files",
            "sum(file_size_in_bytes) as bytes",
            "sum(if(content=0,record_count,0)) as record_count",
        )
    ]


def inventory(spark, output):
    rows = []
    for name in sorted(table_names(spark)):
        row = profile(spark, name)
        print("PROFILE", name, row["data_files"], row["candidates"], flush=True)
        rows.append(row)
    if not rows:
        raise RuntimeError("No Iceberg tables found")
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"time": time.time(), "tables": rows}, indent=2), encoding="utf8")
    tmp.replace(path)
    return rows
