"""Read-only controls over a stable, published ICT business date."""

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


def jdbc(spark, query):
    return (
        spark.read.format("jdbc")
        .option("url", "jdbc:postgresql://postgres:5432/banking_db")
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", "10000")
        .option("dbtable", f"({query}) controls")
        .load()
    )


def compare(frames, keys, columns, amount=None):
    """Group all sides together. Missing keys cannot cancel duplicates or compensating errors."""

    def project(name, df):
        money = F.col(amount).cast("decimal(38,2)") if amount else F.lit(0)
        invalid = reduce(lambda a, b: a | b, [F.col(k).isNull() for k in keys] + [money.isNull()])
        signature = F.xxhash64(F.to_json(F.struct(*columns), {"ignoreNullFields": "false"}))
        orphan = F.col("_orphan") if "_orphan" in df.columns else F.lit(False)
        return df.select(
            *keys,
            F.lit(name).alias("_side"),
            signature.alias("_sig"),
            money.alias("_money"),
            invalid.cast("int").alias("_invalid"),
            orphan.cast("int").alias("_bad_fk"),
        )

    union = reduce(lambda a, b: a.unionByName(b), [project(n, df) for n, df in frames.items()])
    grouped = union.groupBy(*keys).agg(
        *[F.count(F.when(F.col("_side") == n, 1)).alias(n) for n in frames],
        F.min("_sig").alias("lo"),
        F.max("_sig").alias("hi"),
        F.min("_money").alias("low"),
        F.max("_money").alias("high"),
        F.max("_invalid").alias("invalid"),
        F.max("_bad_fk").alias("bad_fk"),
    )
    measures = [
        F.count("*").alias("keys"),
        F.sum("invalid").alias("nulls"),
        F.sum("bad_fk").alias("orphans"),
        F.count_if(F.col("lo") != F.col("hi")).alias("payload"),
        F.count_if(F.col("low") != F.col("high")).alias("amount_errors"),
    ]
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
        if not (k.startswith("rows_") or k == "totals") and ((k == "keys" and not v) or (k != "keys" and v))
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


def transactions(spark, cfg, start, end):
    source = ".".join(ident(v) for v in cfg["source"].split("."))
    key, event, amount = [ident(cfg[x]) for x in ("key", "event", "amount")]
    columns = [ident(c) for c in cfg["columns"]]
    dayexpr = f"({event} + interval '7 hours')::date"
    bounds = f"between date '{start}' and date '{end}'"
    pg = jdbc(
        spark, f"select {key},{amount},{','.join(columns)},{dayexpr} as cob_dt from {source} where {dayexpr} {bounds}"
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
        where ({event}+interval '7 hours')::date {bounds} group by 1,2"""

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


def mirror(spark, spec, day, gold_table=None):
    table = "serving." + ident(spec["name"])
    ice = spark.table("lakehouse." + table)
    keys = spec["key"]
    pg = jdbc(spark, "SELECT * FROM " + table)
    if set(pg.columns) != set(ice.columns):
        raise ValueError(f"Column mismatch for {table}")
    pg = pg.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in ice.schema.fields])
    columns = [c for c in ice.columns if c not in keys]
    sides = {"iceberg": ice, "postgres": pg}
    if gold_table:
        gold = spark.table("lakehouse.gold." + ident(gold_table)).where(f"cob_dt=date '{day}'")
        if set(gold.columns) != set(ice.columns):
            raise ValueError(f"Gold schema mismatch for {table}")
        sides["gold"] = gold.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in ice.schema.fields])
    result = compare(sides, keys, columns)
    if "cob_dt" in ice.columns:
        result["wrong_day"] = ice.where(~F.col("cob_dt").eqNullSafe(F.lit(day).cast("date"))).limit(1).count()
    return result


def history_status(spark, dim, key, day):
    df = spark.table("lakehouse.silver.dim_" + dim)
    state = history(df, key)
    source = spark.table("lakehouse.bronze.core_" + dim).where(f"cob_dt=date '{day}'").select(key)
    active = df.where("is_current=1").select(key)
    state["missing_current"] = source.exceptAll(active).count()
    state["unexpected_current"] = active.exceptAll(source).count()
    return state


def checks(spark, config, start, end, baseline=None):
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
        yield "serving", spec["name"], end, partial(mirror, spark, spec, end, slices.get(spec["name"]))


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
        tasks = checks(spark, config, first.isoformat(), day, args.baseline.isoformat() if args.baseline else None)
        return run(list(tasks), day, args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
