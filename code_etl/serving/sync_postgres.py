"""Synchronize Iceberg current snapshots into PostgreSQL 15+ via COPY.

Use --full to reconcile existing targets after out-of-band changes.
The default skips committed snapshots and applies key-level changes when
Iceberg retains both versions. An expired or replaced base triggers a full
comparison. Selected full-day mirrors use MVCC DELETE and COPY on date advance.
Each target table and its watermark commit together.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from logging import INFO, basicConfig, getLogger
from pathlib import Path
from uuid import uuid4

import yaml

_HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(_HERE.parent / "shared"))

from spark.spark_session import get_spark_session  # noqa: E402

basicConfig(
    level=INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stdout,
)
log = getLogger("serving_sync")

CONFIG_FILE = _HERE / "config" / "serving_sync.yml"
JDBC_URL = "jdbc:postgresql://postgres:5432/banking_db"
SOURCE_PREFIX = "lakehouse.serving"

# Map Spark SQL type → Postgres type. Service serving chỉ dùng kiểu đơn giản;
# kiểu lạ (array/map/struct) không map được → raise để fail loud, không đoán.
SPARK_TO_PG = {
    "StringType": "TEXT",
    "IntegerType": "INTEGER",
    "LongType": "BIGINT",
    "ShortType": "SMALLINT",
    "DoubleType": "DOUBLE PRECISION",
    "FloatType": "REAL",
    "BooleanType": "BOOLEAN",
    "DateType": "DATE",
    "TimestampType": "TIMESTAMP",
    # Trino trả cột `timestamp` (không kèm zone) về Spark dưới dạng NTZ. Thiếu
    # dòng này thì mọi bảng serving có cột timestamp do dbt sinh (ví dụ
    # merchant_payment_notification_current) fail lúc sync.
    "TimestampNTZType": "TIMESTAMP",
    "DecimalType": "NUMERIC",
}


def _jdbc_props() -> dict[str, str]:
    """Đọc credential từ env — thiếu thì lỗi to tiếng, không dùng default đã commit."""
    missing = [name for name in ("POSTGRES_USER", "POSTGRES_PASSWORD") if not os.environ.get(name)]
    if missing:
        raise OSError(f"Thiếu biến môi trường {missing} để ghi serving vào PostgreSQL.")
    return {
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }


def _pg_type(spark_type) -> str:
    """Chuyển một Spark DataType → tên kiểu PostgreSQL."""
    type_name = type(spark_type).__name__
    if type_name == "DecimalType":
        return f"NUMERIC({spark_type.precision},{spark_type.scale})"
    if type_name not in SPARK_TO_PG:
        raise TypeError(f"Không map được kiểu Spark {type_name} sang PostgreSQL.")
    return SPARK_TO_PG[type_name]


def _run_sql(spark, sql: str, props: dict[str, str]) -> None:
    """Chạy một câu DDL/DML trực tiếp qua JDBC (không qua DataFrame)."""
    conn = spark._sc._jvm.java.sql.DriverManager.getConnection(JDBC_URL, props["user"], props["password"])
    try:
        stmt = conn.createStatement()
        stmt.executeUpdate(sql)
        stmt.close()
    finally:
        conn.close()


def _definition(schema, keys):
    columns = [(f.name, _pg_type(f.dataType)) for f in schema.fields]
    names = [name for name, _ in columns]
    if not keys or not set(keys).issubset(names):
        raise ValueError(f"Invalid upsert key {keys} for {names}")
    if any(not re.fullmatch(r"[A-Za-z_]\w*", c) for c in names) or "__removed" in names:
        raise ValueError("Invalid or reserved column in serving schema")
    return names, ", ".join(f'"{name}" {dtype}' for name, dtype in columns)


def _csv_copy(spark, df, conn, target, *, truncate_stmt=None, replace_stmt=None):
    """Use the existing pgJDBC driver, without collecting rows into Python."""
    jvm = spark._jvm
    if spark.sparkContext.master.startswith("local[") or spark.sparkContext.master == "local":
        root = "file:///tmp"
    else:
        root = spark.conf.get("spark.sql.catalog.lakehouse.warehouse").rstrip("/")
    location = f"{root}/_serving_transfer/{uuid4().hex}"
    path = jvm.org.apache.hadoop.fs.Path(location)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    columns = ", ".join(f'"{c}"' for c in df.columns)
    sql = f"COPY {target} ({columns}) FROM STDIN WITH (FORMAT csv, ENCODING 'UTF8')"
    try:
        # Spark's default whitespace trimming on CSV write would corrupt text.
        # PostgreSQL distinguishes unquoted NULL from a quoted empty string.
        df.write.options(
            header="false",
            escape='"',
            nullValue="",
            emptyValue='""',
            ignoreLeadingWhiteSpace="false",
            ignoreTrailingWhiteSpace="false",
            timestampFormat="yyyy-MM-dd HH:mm:ss.SSSSSS",
            timestampNTZFormat="yyyy-MM-dd HH:mm:ss.SSSSSS",
        ).csv(location)
        # Hold the exclusive lock only for transfer, not Spark materialization.
        if truncate_stmt is not None:
            truncate_stmt.executeUpdate("SET LOCAL lock_timeout = '5s'")
            truncate_stmt.executeUpdate(f"TRUNCATE TABLE {target}")
        elif replace_stmt is not None:
            # Materialize first. Readers retain the old snapshot until commit.
            replace_stmt.executeUpdate("SET LOCAL lock_timeout = '5s'")
            replace_stmt.executeUpdate(f"LOCK TABLE {target} IN SHARE ROW EXCLUSIVE MODE")
            # Recheck after locking: a newly added cascading FK must never
            # turn a refresh into deletion of dependent rows.
            if _first(replace_stmt, f"SELECT 1 FROM pg_constraint WHERE confrelid='{target}'::regclass"):
                raise ValueError(f"{target}: referenced mirror, use --full")
            replace_stmt.executeUpdate(f"DELETE FROM {target}")
        copy = conn.getCopyAPI()
        rows = 0
        for part in sorted(fs.listStatus(path), key=lambda f: f.getPath().getName()):
            if part.getPath().getName().startswith("part-"):
                stream = fs.open(part.getPath())
                try:
                    rows += copy.copyIn(sql, stream, 1024 * 1024)
                finally:
                    stream.close()
        return rows
    finally:
        if fs.exists(path) and not fs.delete(path, True):
            raise OSError(f"Cannot clean up {location}")


def _first(stmt, sql):
    rs = stmt.executeQuery(sql)
    try:
        return rs.getString(1) if rs.next() else None
    finally:
        rs.close()


def _delta(current, previous, keys):
    """Full outer join preserves deletes even after an Iceberg overwrite."""
    from functools import reduce
    from operator import or_

    from pyspark.sql import functions as F

    new = current.alias("n")
    old = previous.alias("p")
    joined = new.join(old, keys, "full")
    # A non-null COB date is guaranteed by the snapshot filters on both sides.
    removed = F.col("n.cob_dt").isNull()
    changed = [~F.col(f"n.{c}").eqNullSafe(F.col(f"p.{c}")) for c in current.columns if c not in keys]
    return joined.where(reduce(or_, changed, removed | F.col("p.cob_dt").isNull())).select(
        *[F.col(c if c in keys else f"n.{c}") for c in current.columns], removed.alias("__removed")
    )


def _changes_sql(target, names, keys):
    """Compare a complete staging load once, including stale target keys.

    PostgreSQL 15 MERGE can fetch the target heap for every matching key,
    even when no update is needed. Materialize just the differences first.
    """
    match = " AND ".join(f's."{k}" = t."{k}"' for k in keys)
    fields = [f'COALESCE(s."{c}", t."{c}") AS "{c}"' if c in keys else f's."{c}"' for c in names]
    removed = f's."{keys[0]}" IS NULL'
    changes = [removed, f't."{keys[0]}" IS NULL']
    changes.extend(f't."{c}" IS DISTINCT FROM s."{c}"' for c in names if c not in keys)
    return (
        f"CREATE TEMP TABLE sync_changes ON COMMIT DROP AS "
        f"SELECT {', '.join(fields)}, {removed} AS __removed "
        f"FROM sync_rows s FULL JOIN {target} t ON {match} WHERE {' OR '.join(changes)}"
    )


def _merge_sql(target, names, keys, staging):
    match = " AND ".join(f's."{k}" = t."{k}"' for k in keys)
    cols = ", ".join(f'"{c}"' for c in names)
    values = ", ".join(f's."{c}"' for c in names)
    updates = [c for c in names if c not in keys]
    clauses = [f"MERGE INTO {target} t USING {staging} s ON {match}", "WHEN MATCHED AND s.__removed THEN DELETE"]
    if updates:
        changed = " OR ".join(f't."{c}" IS DISTINCT FROM s."{c}"' for c in updates)
        assignments = ", ".join(f'"{c}" = s."{c}"' for c in updates)
        clauses.append(f"WHEN MATCHED AND ({changed}) THEN UPDATE SET {assignments}")
    clauses.append(f"WHEN NOT MATCHED AND NOT s.__removed THEN INSERT ({cols}) VALUES ({values})")
    return " ".join(clauses)


def _read_snapshot(spark, source, snapshot, day):
    return (
        spark.read.format("iceberg").option("snapshot-id", str(snapshot)).load(source).where(f"cob_dt = DATE '{day}'")
    )


def _publish(spark, conn, stmt, source, target, keys, day, full, reload_day, replace_day):
    # Serialize writers before looking up the source snapshot or the watermark.
    if _first(stmt, f"SELECT pg_try_advisory_xact_lock(hashtextextended('{target}', 0))") != "t":
        raise RuntimeError(f"{target} already has a writer")
    spark.catalog.refreshTable(source)
    ref = spark.sql(f"SELECT snapshot_id FROM {source}.refs WHERE name = 'main'").first()
    if not ref:
        raise ValueError(f"{source}: missing snapshot")
    snapshot = int(ref[0])
    state = f"{target.split('.')[0]}._sync_state"
    exists = _first(stmt, f"SELECT to_regclass('{target}')") is not None
    current = _read_snapshot(spark, source, snapshot, day)
    names, definition = _definition(current.schema, keys)
    key_def = ", ".join(f'"{k}"' for k in keys)
    signature = hashlib.sha256(f"{source}|{definition}|{key_def}".encode()).hexdigest()
    last = None
    if exists and not full:
        last = _first(
            stmt,
            f"""SELECT snapshot_id FROM {state}
            WHERE target_name='{target}' AND relation_id='{target}'::regclass
              AND signature='{signature}' AND cob_dt=DATE '{day}'""",
        )
    # A matching earlier cursor
    # proves the table was managed by this same mapping before rollover.
    rollover = False
    if (reload_day or replace_day) and exists and not full and last is None:
        rollover = bool(
            _first(
                stmt,
                f"""SELECT 1 FROM {state}
            WHERE target_name='{target}' AND relation_id='{target}'::regclass
              AND signature='{signature}' AND cob_dt < DATE '{day}'""",
            )
        )
    if last is not None and int(last) == snapshot:
        log.info("%s unchanged snapshot=%s, skip", target, snapshot)
        return 0

    total = current.count()
    if not total:
        raise ValueError(f"{source}: empty snapshot for {day}, refusing to replace {target}")
    delta = False
    frame = current
    if last is not None:
        # dbt can replace a table, and Iceberg can expire a snapshot. In both
        # cases reconcile the complete slice, never infer changes from appends.
        retained = spark.sql(f"SELECT 1 FROM {source}.snapshots WHERE snapshot_id={int(last)}").first()
        if retained:
            previous = _read_snapshot(spark, source, int(last), day)
            frame = _delta(current, previous, keys)
            delta = True

    if not exists:
        stmt.executeUpdate(f"CREATE TABLE {target} ({definition})")
        if replace_day:
            # Dedicated full-day mirrors create a complete generation of dead tuples on rollover.
            stmt.executeUpdate(
                f"ALTER TABLE {target} SET (autovacuum_vacuum_threshold=1000, "
                "autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_threshold=500, "
                "autovacuum_analyze_scale_factor=0.01, autovacuum_vacuum_cost_limit=400, "
                "autovacuum_vacuum_cost_delay=2)"
            )
        copied = _csv_copy(spark, frame, conn, target)
        if copied != total:
            raise ValueError(f"Expected {total} rows, copied {copied}")
        stmt.executeUpdate(f"ALTER TABLE {target} ADD PRIMARY KEY ({key_def})")
        affected = copied
        mode = "bootstrap"
    elif rollover:
        # Ordered keys keep B-tree writes local even when the index is
        # larger than shared_buffers. Keep small marts free of a shuffle.
        if total >= 1_000_000:
            frame = frame.orderBy(*keys)
        if reload_day:
            copied = _csv_copy(spark, frame, conn, target, truncate_stmt=stmt)
            mode = "reload_day"
        else:
            copied = _csv_copy(spark, frame, conn, target, replace_stmt=stmt)
            mode = "replace_day"
        actual = int(_first(stmt, f"SELECT count(*) FROM {target}"))
        if copied != total or actual != total:
            raise ValueError(f"{target}: expected {total}, copied {copied}, found {actual}")
        affected = copied
    else:
        mode = "delta" if delta else "reconcile"
        extra = ", __removed BOOLEAN NOT NULL" if delta else ""
        definition = ", ".join(
            f'"{f.name}" {_pg_type(f.dataType)}' + (" NOT NULL" if f.name in keys else "")
            for f in current.schema.fields
        )
        stmt.executeUpdate(f"CREATE TEMP TABLE sync_rows ({definition}{extra}) ON COMMIT DROP")
        copied = _csv_copy(spark, frame, conn, "sync_rows")
        if not delta and copied != total:
            raise ValueError(f"Expected {total} rows, copied {copied}")
        affected = 0
        if copied:
            stmt.executeUpdate("ANALYZE sync_rows")
            staging = "sync_rows"
            if not delta:
                stmt.executeUpdate("SET LOCAL work_mem = '64MB'")
                stmt.executeUpdate(_changes_sql(target, names, keys))
                stmt.executeUpdate("ANALYZE sync_changes")
                staging = "sync_changes"
            if _first(stmt, f"SELECT 1 FROM {staging} LIMIT 1"):
                affected = stmt.executeUpdate(_merge_sql(target, names, keys, staging))
        actual = int(_first(stmt, f"SELECT count(*) FROM {target}"))
        if actual != total:
            raise ValueError(f"{target}: expected {total}, found {actual}")
    stmt.executeUpdate(f"""INSERT INTO {state} (target_name, relation_id, signature, cob_dt, snapshot_id, row_count)
        VALUES ('{target}', '{target}'::regclass, '{signature}', DATE '{day}', {snapshot}, {total})
        ON CONFLICT (target_name) DO UPDATE SET relation_id=excluded.relation_id, signature=excluded.signature,
            cob_dt=excluded.cob_dt, snapshot_id=excluded.snapshot_id, row_count=excluded.row_count""")
    log.info("%s mode=%s total=%s copied=%s affected=%s snapshot=%s", target, mode, total, copied, affected, snapshot)
    return total


def upsert_table(
    spark, source_table, target_table, keys, cob_dt, props, *, full=False, reload_day=False, replace_day=False
):
    """Commit data and cursor together, one transaction per serving table."""
    day = date.fromisoformat(cob_dt).isoformat()
    for name in (source_table, target_table):
        if not re.fullmatch(r"[a-z_]\w*(?:\.[a-z_]\w*)+", name):
            raise ValueError(f"Invalid table name: {name}")
    conn = spark._sc._jvm.java.sql.DriverManager.getConnection(JDBC_URL, props["user"], props["password"])
    try:
        conn.setAutoCommit(False)
        stmt = conn.createStatement()
        result = _publish(spark, conn, stmt, source_table, target_table, keys, day, full, reload_day, replace_day)
        conn.commit()
        log.info("IO_COMMIT %s rows=%s", target_table, result)
        return result
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def load_config(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sync Iceberg serving → PostgreSQL serving")
    parser.add_argument("--cob_dt", required=True, help="Business date YYYY-MM-DD")
    parser.add_argument("--config", default=str(CONFIG_FILE), help="Đường dẫn YAML config")
    parser.add_argument("--only", default="", help="Danh sách tên bảng, phân tách bằng dấu phẩy")
    parser.add_argument("--full", action="store_true", help="Reconcile all rows, ignoring saved snapshot pointers")
    parser.add_argument(
        "--reload-day",
        action="store_true",
        help="Maintenance window only: TRUNCATE and COPY on advancing COB date. Blocks readers.",
    )
    parser.add_argument("--workers", type=int, choices=(1, 2), default=1, help="Concurrent table transactions")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    cob_dt = date.fromisoformat(args.cob_dt).isoformat()
    config = load_config(Path(args.config))
    schema = config["target_schema"]
    if not re.fullmatch(r"[a-z_]\w*", schema):
        raise ValueError("Invalid target schema")
    tables = config["tables"]
    names = {spec["name"] for spec in tables}
    if not tables or len(names) != len(tables):
        raise ValueError("Expected a nonempty set of distinct serving tables")
    if args.only:
        wanted = {t.strip() for t in args.only.split(",") if t.strip()}
        if not wanted or wanted - names:
            raise ValueError("Expected known serving tables in --only")
        tables = [t for t in tables if t["name"] in wanted]

    props = _jdbc_props()
    spark = get_spark_session("serving-sync")
    try:
        _run_sql(spark, f"CREATE SCHEMA IF NOT EXISTS {schema}", props)
        _run_sql(
            spark,
            f"""CREATE TABLE IF NOT EXISTS {schema}._sync_state (
            target_name TEXT PRIMARY KEY, relation_id OID NOT NULL, signature TEXT NOT NULL,
            cob_dt DATE NOT NULL, snapshot_id BIGINT NOT NULL, row_count BIGINT NOT NULL)""",
            props,
        )

        def publish(spec):
            name = spec["name"]
            try:
                rows = upsert_table(
                    spark,
                    f"{SOURCE_PREFIX}.{name}",
                    f"{schema}.{name}",
                    spec["key"],
                    cob_dt,
                    props,
                    full=args.full,
                    reload_day=args.reload_day,
                    replace_day=spec.get("replace_day") is True,
                )
                return "synced" if rows else "unchanged"
            except Exception as exc:  # noqa: BLE001 — report all failures, then fail the task
                # Spark and PostgreSQL errors can contain values from rejected rows.
                detail = str(exc) if isinstance(exc, (ValueError, TypeError)) else type(exc).__name__
                log.error("Sync failed for %s: %s", name, detail[:250])
                return "failed"

        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            results = list(pool.map(publish, tables))
        log.info(
            "Serving sync: %s synced, %s unchanged, %s failed",
            results.count("synced"),
            results.count("unchanged"),
            results.count("failed"),
        )
        return int("failed" in results)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
