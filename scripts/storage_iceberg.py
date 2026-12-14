"""Spark read/write workload and rollback check on a dedicated lab table."""

import json
import sys
import time
from pathlib import Path

TABLE = "lakehouse.bronze.ha_storage_probe"


def query(spark):
    started = time.monotonic()
    rows = spark.sql("SELECT count(*),sum(txn_id) FROM lakehouse.bronze.core_txn_account").first()
    if rows[0] != 1200000 or rows[1] is None:
        raise ValueError("Source scan mismatch")
    return dict(latency=time.monotonic() - started, checksum=int(rows[1]))


def current(spark):
    return spark.sql(f"SELECT snapshot_id FROM {TABLE}.history ORDER BY made_current_at DESC LIMIT 1").first()[0]


def audit(spark):
    import boto3

    from scripts.storage_probe import objects

    inventory = objects(boto3.client("s3", endpoint_url="http://minio:9000"))

    def exists(path):
        key = path.replace("s3a://lakehouse/", "").replace("s3://lakehouse/", "")
        if not inventory.get(key):
            raise ValueError(f"Missing or empty Iceberg file: {key}")

    stats = dict(tables=0, snapshots=0, manifests=0, files=0)
    for ns in spark.sql("SHOW NAMESPACES IN lakehouse").collect():
        for row in spark.sql(f"SHOW TABLES IN lakehouse.{ns[0]}").collect():
            name = f"lakehouse.{ns[0]}.{row.tableName}"
            table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
            exists(table.operations().current().metadataFileLocation())
            stats["tables"] += 1
            snap = table.currentSnapshot()
            if snap is None:
                continue
            stats["snapshots"] += 1
            exists(snap.manifestListLocation())
            for manifest in snap.allManifests(table.io()):
                exists(manifest.path())
                stats["manifests"] += 1
            tasks = table.newScan().useSnapshot(snap.snapshotId()).planFiles()
            try:
                iterator = tasks.iterator()
                while iterator.hasNext():
                    task = iterator.next()
                    exists(task.file().path())
                    stats["files"] += 1
                    for delete in task.deletes():
                        exists(delete.path())
            finally:
                tasks.close()
    return stats


def main():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from code_etl.cdc.base_job.cdc_streaming import create_spark_session

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        mode = sys.argv[1]
        if mode == "audit":
            result = audit(spark)
        elif mode == "prepare":
            spark.sql(f"CREATE TABLE {TABLE} USING iceberg AS SELECT id FROM range(10000)")
            query(spark)
            result = dict(snapshot=current(spark), **query(spark))
        elif mode == "write":
            query(spark)
            Path("/tmp/minio-spark-ready").write_text("ready")
            for i in range(1, 7):
                spark.sql(f"INSERT INTO {TABLE} SELECT id + {10000 * i} FROM range(10000)")
                time.sleep(1)
            if spark.table(TABLE).count() != 70000:
                raise ValueError("Missing writes")
            result = query(spark)
        elif mode == "rollback":
            snapshot = int(sys.argv[2])
            if spark.table(TABLE).count() != 70000 or current(spark) == snapshot:
                raise ValueError("Unexpected pre-rollback state")
            spark.sql(f"CALL lakehouse.system.rollback_to_snapshot('bronze.ha_storage_probe',{snapshot})")
            if current(spark) != snapshot or spark.table(TABLE).count() != 10000:
                raise ValueError("Rollback failed")
            result = query(spark)
        else:
            raise ValueError(mode)
        print("STORAGE", json.dumps(result), flush=True)
        Path("/tmp/storage-" + mode + ".json").write_text(json.dumps(result))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
