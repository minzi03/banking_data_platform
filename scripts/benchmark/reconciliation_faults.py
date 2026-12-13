"""Read-only Spark fault probes. Only derived DataFrames are changed."""

import argparse
import json
import sys
import time
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from code_etl.shared.ops.e2e_reconciliation import add_fk, compare, failures, history, jdbc


def probe(spark, day):
    # Keep the full keys and original types. Never print row contents or write a table.
    base = (
        spark.table("lakehouse.silver.fact_txn_account")
        .where(F.col("cob_dt") == day)
        .orderBy("txn_id")
        .limit(1000)
        .cache()
    )
    keys = [r.txn_id for r in base.select("txn_id").orderBy("txn_id").limit(2).collect()]
    if len(set(keys)) < 2:
        raise ValueError("Choose a business date with at least two transactions")
    first, second = [F.col("txn_id") == i for i in keys]
    results = {}

    def check(label, stats, expected):
        detected = sorted(failures(stats))
        if sorted(expected) != detected:
            raise AssertionError(f"{label}: expected {expected}, got {detected}")
        results[label] = detected

    def tx(label, altered, *expected):
        stats = compare(
            {"source": base, "silver": altered}, ["txn_id"], ["customer_id", "debit_credit", "cob_dt"], "txn_amount"
        )
        check(label, stats, expected)

    tx("clean", base)
    tx("missing", base.where(~first), "missing_silver")
    tx("duplicate", base.unionByName(base.where(first)), "duplicate_silver")
    tx("same_row_count", base.where(~first).unionByName(base.where(second)), "missing_silver", "duplicate_silver")
    tx(
        "offsetting_amounts",
        base.withColumn("txn_amount", F.col("txn_amount") + F.when(first, 1).when(second, -1).otherwise(0)),
        "amount_errors",
    )
    tx("null_amount", base.withColumn("txn_amount", F.when(~first, F.col("txn_amount"))), "nulls")
    tx(
        "wrong_direction",
        base.withColumn("debit_credit", F.when(first, "X").otherwise(F.col("debit_credit"))),
        "payload",
    )
    tx(
        "wrong_day",
        base.withColumn("cob_dt", F.when(first, F.date_add("cob_dt", 1)).otherwise(F.col("cob_dt"))),
        "payload",
    )
    altered = base.withColumn("customer_sk", F.when(first, "missing").otherwise(F.col("customer_sk")))
    tx("wrong_scd_reference", add_fk(spark, altered, ["customer"]), "orphans")
    base.unpersist()

    dim = spark.table("lakehouse.silver.dim_customer").where("is_current=1").limit(20)
    repeated = dim.unionByName(dim.limit(1))
    check("overlap", history(repeated, "customer_id"), ["multiple_current", "overlap"])
    current = spark.table("lakehouse.silver.dim_account_current").orderBy("account_id").limit(20)
    if current.count() < 2:
        raise ValueError("CDC account fixture missing")
    batch = spark.table("lakehouse.silver.dim_account").where("is_current=1").orderBy("account_id").limit(20)
    delayed = current.orderBy("account_id").limit(19)
    check("cdc_lag", compare({"batch": batch, "cdc": delayed}, ["account_id"], ["balance"]), ["missing_cdc"])
    check("cdc_recovered", compare({"batch": batch, "cdc": current}, ["account_id"], ["balance"]), [])
    for stage, layer in [
        ("gold", "gold.customer_transaction_summary"),
        ("postgres", "serving.customer_transaction_summary_current"),
    ]:
        frame = spark.table("lakehouse." + layer).where(F.col("cob_dt") == day).orderBy("customer_id").limit(20)
        col = "total_txn_amount_30d"
        actual = (
            jdbc(
                spark,
                "SELECT customer_id,total_txn_amount_30d FROM serving.customer_transaction_summary_current ORDER BY customer_id LIMIT 20",
            )
            if stage == "postgres"
            else frame
        )
        check(stage + "_clean", compare({"expected": frame, stage: actual}, ["customer_id"], [col], col), [])
        changed = actual.withColumn(col, F.col(col) + 1)
        check(
            stage + "_kpi",
            compare({"expected": frame, stage: changed}, ["customer_id"], [col], col),
            ["amount_errors", "payload"],
        )
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cob_dt", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("ReconciliationFaults").getOrCreate()
    try:
        start = time.monotonic()
        results = probe(spark, args.cob_dt)
        print("RESULT", round(time.monotonic() - start, 3), json.dumps(results))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
