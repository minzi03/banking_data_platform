"""Controls over a stable, published ICT business date."""

import argparse
import json
import os
import re
import time
from datetime import date
from functools import partial, reduce
from pathlib import Path

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
CONFIG = Path(__file__).with_suffix(".yml")


def ident(name):
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError(f"Unexpected identifier {name}")
    return name


JDBC_URL = "jdbc:postgresql://postgres:5432/banking_db"


def jdbc(spark, query, partition=None):
    reader = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", "10000")
        .option("dbtable", f"({query}) controls")
    )
    if partition:
        key, lo, hi = partition
        if hi > lo:
            reader = (
                reader.option("partitionColumn", key)
                .option("lowerBound", lo)
                .option("upperBound", hi)
                .option("numPartitions", 3)
            )
    return reader.load()


def compare(frames, keys, columns, amount=None, *, expected_day=None, partitions=None):
    """Group all sides together. Missing keys cannot cancel duplicates or compensating errors."""

    # Equal values may have different Spark encodings (e.g. INT vs BIGINT
    # for recomputed Gold counts). Use the original canonical representation then.
    typed = len({tuple(df.schema[c].dataType for c in columns) for df in frames.values()}) == 1

    # The large mirrors carry no separate money or FK diagnostics. Their
    # amount fields are still compared as part of the full payload. When
    # there is no amount argument and no _orphan field on any side, the
    # corresponding inputs are constants 0 and False for every row. Compute
    # their zero error counts once instead of shuffling both constants.
    narrow_mirror = (
        partitions is not None and amount is None and all("_orphan" not in f.columns for f in frames.values())
    )

    def project(side, df):
        money = F.col(amount).cast("decimal(38,2)") if amount else F.lit(0)
        invalid = reduce(lambda a, b: a | b, [F.col(k).isNull() for k in keys] + [money.isNull()])
        # Spark skips nulls when hashing. Include their positions as part of the signature.
        nulls = F.xxhash64(*[F.col(c).isNull() for c in columns])
        signature = (
            F.xxhash64(nulls, *columns)
            if typed
            else F.xxhash64(F.to_json(F.struct(*columns), {"ignoreNullFields": "false"}))
        )
        orphan = F.col("_orphan") if "_orphan" in df.columns else F.lit(False)
        wrong_day = (
            F.lit(False) if expected_day is None else ~F.col("cob_dt").eqNullSafe(F.lit(expected_day).cast("date"))
        )
        fields = [*keys, F.lit(side).alias("_side"), signature.alias("_sig"), wrong_day.cast("int").alias("_wrong_day")]
        if not narrow_mirror:
            fields.extend(
                [money.alias("_money"), invalid.cast("int").alias("_invalid"), orphan.cast("int").alias("_bad_fk")]
            )
        return df.select(*fields)

    union = reduce(lambda a, b: a.unionByName(b), [project(i, df) for i, df in enumerate(frames.values())])
    # Almost every input key is unique per mirror. Partition the narrow
    # projections together before aggregation to avoid building large partial
    # hash maps in each input partition. Keep the same per-key checks below.
    if partitions is not None:
        if partitions < 1:
            raise ValueError("Expected positive mirror partition count")
        union = union.repartition(partitions, *keys)
    metrics = [
        *[F.count(F.when(F.col("_side") == i, 1)).alias(n) for i, n in enumerate(frames)],
        F.min("_sig").alias("lo"),
        F.max("_sig").alias("hi"),
        F.max("_wrong_day").alias("bad_day"),
    ]
    if not narrow_mirror:
        metrics.extend(
            [
                F.min("_money").alias("low"),
                F.max("_money").alias("high"),
                F.max("_invalid").alias("invalid"),
                F.max("_bad_fk").alias("bad_fk"),
            ]
        )
    grouped = union.groupBy(*keys).agg(*metrics)
    # A grouped key is null exactly when the corresponding input key is null.
    invalid_key = reduce(lambda a, b: a | b, [F.col(k).isNull() for k in keys])
    measures = [
        F.count("*").alias("keys"),
        (F.count_if(invalid_key) if narrow_mirror else F.sum("invalid")).alias("nulls"),
        (F.lit(0) if narrow_mirror else F.sum("bad_fk")).alias("orphans"),
        F.count_if(F.col("lo") != F.col("hi")).alias("payload"),
        (F.lit(0) if narrow_mirror else F.count_if(F.col("low") != F.col("high"))).alias("amount_errors"),
    ]
    if expected_day is not None:
        measures.append(F.max("bad_day").alias("wrong_day"))
    for name in frames:
        measures.extend(
            [
                F.sum(name).alias("rows_" + name),
                F.count_if(F.col(name) == 0).alias("missing_" + name),
                F.count_if(F.col(name) > 1).alias("duplicate_" + name),
            ]
        )
    result = grouped.agg(*measures).first().asDict()
    return {k: v or 0 for k, v in result.items()}


def failures(result):
    if "keys" not in result:
        raise ValueError("Missing key count")
    return [
        k
        for k, v in result.items()
        if not (k.startswith("rows_") or k in ("verified_snapshot", "totals"))
        and ((k == "keys" and not v and not result.get("verified_snapshot")) or (k != "keys" and v))
    ]


def add_fk(spark, df, dimensions):
    df = df.withColumn("_orphan", F.lit(False))
    for dim in dimensions:
        key = dim + "_id"
        sk = dim + "_sk"
        hist = spark.table("lakehouse.silver.dim_" + dim)
        if sk in df.columns and sk in hist.columns:
            first = hist.agg(F.min("effective_from")).first()[0]
            lookup = hist.select(key, sk, "effective_from", "effective_to").withColumn("_found", F.lit(True))
            df = df.join(F.broadcast(lookup), [key, sk], "left")
            miss = F.col("_found").isNull() | ~F.greatest("cob_dt", F.lit(first)).between(
                F.col("effective_from"), F.col("effective_to")
            )
            df = df.withColumn("_orphan", F.col("_orphan") | miss).drop("_found", "effective_from", "effective_to")
        else:
            lookup = hist.select(key).distinct().withColumn("_found", F.lit(True))
            df = df.join(F.broadcast(lookup), key, "left")
            df = df.withColumn("_orphan", F.col("_orphan") | (F.col(key).isNotNull() & F.col("_found").isNull())).drop(
                "_found"
            )
    return df


def source_window(event, start, end):
    """Inclusive ICT days over PostgreSQL TIMESTAMP columns stored in UTC."""
    event = ident(event)
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first > last:
        raise ValueError("Expected start <= end")
    # Shift the two midnight boundaries instead of casting every source row.
    return f"{event} >= date '{first}' - interval '7 hours' and {event} < (date '{last}' + 1) - interval '7 hours'"


def transactions(spark, cfg, start, end):
    source = ".".join(ident(v) for v in cfg["source"].split("."))
    key, event, amount = [ident(cfg[x]) for x in ("key", "event", "amount")]
    columns = [ident(c) for c in cfg["columns"]]
    dayexpr = f"({event} + interval '7 hours')::date"
    bounds = f"between date '{start}' and date '{end}'"
    pg = jdbc(
        spark,
        f"select {key},{amount},{','.join(columns)},{dayexpr} as cob_dt from {source} "
        f"where {source_window(event, start, end)}",
    )
    bronze = spark.table("lakehouse.bronze." + cfg["bronze"]).where("cob_dt " + bounds)
    silver = spark.table("lakehouse.silver." + cfg["silver"]).where("cob_dt " + bounds)
    sides = {"source": pg, "bronze": bronze, "silver": add_fk(spark, silver, cfg["dimensions"])}
    if "cdc" in cfg:
        sides["cdc"] = (
            spark.table("lakehouse.silver." + cfg["cdc"])
            .withColumn("cob_dt", F.to_date(F.from_utc_timestamp(F.timestamp_micros(F.col(event)), "Asia/Ho_Chi_Minh")))
            .where("cob_dt " + bounds)
        )
    return compare(sides, [key], ["cob_dt", *columns], amount)


def money_buckets(spark, cfg, start, end):
    """Independent signed totals per currency and direction/type/refund flag."""
    source = ".".join(ident(v) for v in cfg["source"].split("."))
    event, amount, control = [ident(cfg[x]) for x in ("event", "amount", "control")]
    currency = "currency" if "currency" in cfg["columns"] else "'VND'"
    bounds = f"between date '{start}' and date '{end}'"
    query = f"""select {currency} as unit,cast({control} as varchar) as kind,count(*) as n,
        cast(sum({amount}) as decimal(38,2)) as total from {source}
        where {source_window(event, start, end)} group by 1,2"""

    def buckets(df):
        if len(df) > 500:
            raise ValueError("Unexpected control cardinality")
        return sorted((str(r.unit), str(r.kind), int(r.n), str(r.total)) for r in df)

    expected = buckets(jdbc(spark, query).limit(501).collect())
    result = {"keys": len(expected), "totals": expected}
    for layer in ("bronze", "silver"):
        values = spark.sql(f"""select {currency} as unit,cast({control} as string) as kind,count(*) n,
            cast(sum({amount}) as decimal(38,2)) as total from lakehouse.{layer}.{cfg[layer]}
            where cob_dt {bounds} group by 1,2 limit 501""")
        result[layer + "_difference"] = int(buckets(values.collect()) != expected)
    return result


def history(df, key):
    from pyspark.sql import Window

    w = Window.partitionBy(key).orderBy("effective_from", "effective_to").rowsBetween(Window.unboundedPreceding, -1)
    frame = df.withColumn("previous_end", F.max("effective_to").over(w))
    invalid = F.expr(f"""{key} is null or effective_from is null or effective_to is null
        or effective_from>effective_to or is_current is null or is_current not in (0,1)
        or (is_current=1) <> (effective_to=date '9999-12-31')""")
    groups = frame.groupBy(key).agg(
        F.sum("is_current").alias("active"),
        F.count_if(invalid).alias("invalid"),
        F.count_if(F.col("previous_end") >= F.col("effective_from")).alias("overlap"),
    )
    return (
        groups.agg(
            F.count("*").alias("keys"),
            F.sum("invalid").alias("invalid"),
            F.sum("overlap").alias("overlap"),
            F.count_if(F.col("active") > 1).alias("multiple_current"),
        )
        .first()
        .asDict()
    )


def current(spark, name, cols):
    key = cols[0]
    source = jdbc(spark, "SELECT " + ",".join(map(ident, cols)) + " FROM core_banking." + ident(name))
    table = "lakehouse.silver.dim_" + name
    return compare(
        {"source": source, "batch": spark.table(table).where("is_current=1"), "cdc": spark.table(table + "_current")},
        [key],
        cols[1:],
        "balance" if name == "account" else None,
    )


def summary(spark, day, published):
    # Inclusive D-30..D, not a month boundary. PK uniqueness is checked independently.
    expected = spark.sql(f"""
    WITH a AS (
      SELECT customer_id, count(*) n, sum(abs(txn_amount)) amount,
        count_if(debit_credit='C') credit, count_if(debit_credit='D') debit
      FROM lakehouse.silver.fact_txn_account WHERE cob_dt BETWEEN date_sub(date '{day}',30) AND date '{day}'
      GROUP BY customer_id
    ), b AS (
      SELECT customer_id,count(*) n,
        sum(if(txn_type not in ('REFUND','REVERSAL'),txn_amount,0)) amount
      FROM lakehouse.silver.fact_card_txn WHERE cob_dt BETWEEN date_sub(date '{day}',30) AND date '{day}'
        AND status='SUCCESS' GROUP BY customer_id
    )
    SELECT c.customer_id,coalesce(a.n,0) acct_txn_count_30d,coalesce(a.amount,0) acct_txn_amount_30d,
      coalesce(a.credit,0) acct_credit_count_30d,coalesce(a.debit,0) acct_debit_count_30d,
      coalesce(b.n,0) card_txn_count_30d,coalesce(b.amount,0) card_txn_amount_30d,
      coalesce(a.n,0)+coalesce(b.n,0) total_txn_count_30d,
      coalesce(a.amount,0)+coalesce(b.amount,0) total_txn_amount_30d
    FROM lakehouse.silver.dim_customer c LEFT JOIN a USING(customer_id) LEFT JOIN b USING(customer_id)
    WHERE date '{day}' BETWEEN c.effective_from AND c.effective_to""")
    gold = spark.table("lakehouse.gold.customer_transaction_summary").where(f"cob_dt=date '{day}'")
    frames = {"recomputed": expected, "gold": gold}
    if published:
        frames["dbt"] = spark.table("lakehouse.serving.customer_transaction_summary_current")
    return compare(frames, ["customer_id"], expected.columns[1:], "total_txn_amount_30d")


TRACKED = {"aml_monitoring_current", "fraud_risk_txn_current"}


def snapshot_proof(spark, name, gold_table, day, pg_identity):
    """Include both Iceberg table identities, not just the publication date."""
    from hashlib import sha256

    parts = ["v1", name, gold_table, day, pg_identity]
    util = spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util
    for table in ("serving." + name, "gold." + gold_table):
        path = "lakehouse." + table
        spark.catalog.refreshTable(path)
        ice = util.loadIcebergTable(spark._jsparkSession, path)
        ice.refresh()
        parts.extend([path, ice.location(), str(ice.currentSnapshot().snapshotId()), str(ice.schema())])
    return sha256(json.dumps(parts).encode()).hexdigest()


def read_journal(stmt, table):
    rs = stmt.executeQuery("SELECT to_regclass('serving._reconciliation')")
    rs.next()
    if rs.getString(1) is None:
        return None
    rs = stmt.executeQuery(f"""
        SELECT revision, CASE WHEN verified_at > now() - interval '7 days' THEN proof END,
               array_to_string(dirty, ','),
               json_build_array(target::oid, pg_relation_filenode(target),
                   (SELECT json_agg(ROW(attname, atttypid, atttypmod) ORDER BY attnum)
                      FROM pg_attribute WHERE attrelid=target AND attnum>0 AND NOT attisdropped),
                   (SELECT json_agg(ROW(oid, xmin::text) ORDER BY oid)
                      FROM pg_trigger WHERE tgrelid=target AND NOT tgisinternal))::text
          FROM serving._reconciliation
         WHERE target = '{table}'::regclass AND 4 = (
               SELECT count(*) FROM pg_trigger WHERE tgrelid = target AND tgenabled = 'A'
                 AND tgfoid = to_regprocedure('serving.record_reconciliation_change()')
                 AND tgname IN ('reconcile_insert','reconcile_update','reconcile_delete','reconcile_truncate'))
    """)
    if not rs.next():
        raise RuntimeError("Missing or disabled reconciliation triggers. Reinstall the journal.")
    return rs.getLong(1), rs.getString(2), sorted({int(x) for x in rs.getString(3).split(",") if x}), rs.getString(4)


def journaled_mirror(spark, spec, day, gold_table, force):
    """Compare only PG changes against an unchanged pair of already checked snapshots."""
    name = ident(spec["name"])
    table = "serving." + name
    conn = spark.sparkContext._jvm.java.sql.DriverManager.getConnection(
        JDBC_URL, os.environ["POSTGRES_USER"], os.environ["POSTGRES_PASSWORD"]
    )
    try:
        stmt = conn.createStatement()
        journal = read_journal(stmt, table)
        if journal is None:
            return mirror(spark, spec, day, gold_table)
        revision, previous, dirty, pg_identity = journal
        proof = snapshot_proof(spark, name, ident(gold_table), day, pg_identity)
        reuse = not force and proof == previous
        counts = mirror(spark, spec, day, gold_table, dirty if reuse else None)
        if failures(counts):
            return counts
        if read_journal(stmt, table) != journal:
            raise RuntimeError("PostgreSQL changed during reconciliation")
        if snapshot_proof(spark, name, gold_table, day, pg_identity) != proof:
            raise RuntimeError("Iceberg changed during reconciliation")
        # A concurrent writer advances the revision in its own transaction.
        # Never clear keys observed after the start of this comparison.
        updated = stmt.executeUpdate(f"""
            UPDATE serving._reconciliation SET revision = revision + 1, proof = '{proof}',
                   dirty = '{{}}', verified_at = {"verified_at" if reuse else "clock_timestamp()"}
             WHERE target = '{table}'::regclass AND revision = {int(revision)}
        """)
        if updated != 1:
            raise RuntimeError("PostgreSQL changed during reconciliation")
        return counts
    finally:
        conn.close()


def mirror(spark, spec, day, gold_table=None, dirty=None):
    table = "serving." + ident(spec["name"])
    ice = spark.table("lakehouse." + table)
    keys = spec["key"]
    query = "SELECT * FROM " + table
    bounds = None
    if dirty is not None:
        if not dirty:
            return {"keys": 0, "verified_snapshot": 1}
        query += " WHERE txn_id IN (" + ",".join(str(int(i)) for i in dirty) + ")"
        ice = ice.where(F.col("txn_id").isin(dirty))
    elif spec["name"] in TRACKED:
        lo, hi = jdbc(spark, "SELECT min(txn_id), max(txn_id) FROM " + table).first()
        if lo is not None:
            bounds = ("txn_id", lo, hi)
    pg = jdbc(spark, query, bounds)
    if set(pg.columns) != set(ice.columns):
        raise ValueError(f"Column mismatch for {table}")
    pg = pg.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in ice.schema.fields])
    columns = [c for c in ice.columns if c not in keys]
    sides = {"iceberg": ice, "postgres": pg}
    if gold_table:
        gold = spark.table("lakehouse.gold." + ident(gold_table)).where(f"cob_dt=date '{day}'")
        if dirty is not None:
            gold = gold.where(F.col("txn_id").isin(dirty))
        if set(gold.columns) != set(ice.columns):
            raise ValueError(f"Gold schema mismatch for {table}")
        sides["gold"] = gold.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in ice.schema.fields])
    partitions = None
    if dirty is None and spec["name"] in TRACKED:
        setting = spark.sparkContext.getConf().get("spark.banking.mirrorPartitions")
        if setting is not None:
            partitions = int(setting)
    result = compare(sides, keys, columns, expected_day=day if "cob_dt" in ice.columns else None, partitions=partitions)
    if dirty is not None:
        result["verified_snapshot"] = 1
        result["rows_requested"] = len(dirty)
    return result


def history_status(spark, dim, key, day):
    df = spark.table("lakehouse.silver.dim_" + dim)
    state = history(df, key)
    source = spark.table("lakehouse.bronze.core_" + dim).where(f"cob_dt=date '{day}'").select(key)
    active = df.where("is_current=1").select(key)
    state["missing_current"] = source.exceptAll(active).count()
    state["unexpected_current"] = active.exceptAll(source).count()
    return state


def checks(spark, config, start, end, baseline=None, incremental=False):
    from datetime import timedelta

    periods = [(start, end)]
    if baseline:
        periods = [(start, baseline), ((date.fromisoformat(baseline) + timedelta(days=1)).isoformat(), end)]
    for lo, hi in periods:
        for name, cfg in config["transactions"].items():
            yield "transactions", name, hi, partial(transactions, spark, cfg, lo, hi)
            yield "money", name, hi, partial(money_buckets, spark, cfg, lo, hi)
        yield "gold", "customer_transaction_summary", hi, partial(summary, spark, hi, hi == end)
    for name, key in config["history"].items():
        yield "scd", name, end, partial(history_status, spark, name, key, end)
    for name, cols in config["current"].items():
        yield "cdc", name, end, partial(current, spark, name, cols)
    specs = yaml.safe_load((ROOT / "serving/config/serving_sync.yml").read_text(encoding="utf8"))["tables"]
    if not specs or len({s["name"] for s in specs}) != len(specs):
        raise ValueError("Missing or duplicate serving configuration")
    slices = config["gold_slices"]
    if not slices or set(slices) - {spec["name"] for spec in specs}:
        raise ValueError("Invalid Gold mapping")
    for spec in specs:
        name = spec["name"]
        task = partial(mirror, spark, spec, end, slices.get(name))
        if incremental and name in TRACKED and spec["key"] == ["txn_id"] and name in slices:
            task = partial(journaled_mirror, spark, spec, end, slices[name], baseline is not None or start != end)
        yield "serving", name, end, task


def publish(path, report):
    from uuid import uuid4

    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(f".{uuid4().hex}.tmp")
    try:
        temp.write_text(json.dumps(report, indent=2), encoding="utf8")
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def run(tasks, day, output):
    import logging

    started = time.monotonic()
    rows = []
    for stage, name, scope, fn in tasks:
        tick = time.monotonic()
        try:
            counts = fn()
            errors = failures(counts)
        except Exception as exc:
            logging.exception("Reconciliation failed for %s.%s", stage, name)
            counts = {}
            errors = [type(exc).__name__]
        row = dict(
            stage=stage, name=name, scope=scope, seconds=round(time.monotonic() - tick, 3), counts=counts, errors=errors
        )
        rows.append(row)
        print("CONTROL", stage, name, scope, row["seconds"], errors, flush=True)
    if not rows:
        raise ValueError("No reconciliation checks configured")
    report = dict(
        day=day,
        time=time.time(),
        seconds=round(time.monotonic() - started, 3),
        failed=sum(bool(row["errors"]) for row in rows),
        checks=rows,
    )
    publish(output, report)
    print("RESULT", len(rows), report["failed"], report["seconds"], flush=True)
    return int(report["failed"] > 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cob_dt", type=date.fromisoformat, required=True)
    parser.add_argument("--from-date", type=date.fromisoformat)
    parser.add_argument("--baseline", type=date.fromisoformat)
    parser.add_argument("--output", type=Path, default=Path("/var/run/iceberg/reconciliation.json"))
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Use optional PostgreSQL change journal for verified same-day mirrors",
    )
    args = parser.parse_args()
    first = args.from_date or args.cob_dt
    if first > args.cob_dt or (args.baseline and not first <= args.baseline < args.cob_dt):
        parser.error("Expected from-date <= baseline < cob_dt")
    config = yaml.safe_load(CONFIG.read_text(encoding="utf8"))
    if not all(config.get(k) for k in ("transactions", "history", "current")):
        parser.error("Empty configuration")
    spark = (
        SparkSession.builder.appName("EndToEndReconciliation").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        day = args.cob_dt.isoformat()
        tasks = checks(
            spark,
            config,
            first.isoformat(),
            day,
            args.baseline.isoformat() if args.baseline else None,
            args.incremental,
        )
        return run(list(tasks), day, args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
