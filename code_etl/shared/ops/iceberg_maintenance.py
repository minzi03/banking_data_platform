"""Iceberg maintenance. Scheduled optimization never deletes snapshot history."""

from __future__ import annotations

import argparse
import logging
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from spark.spark_session import get_spark_session

logger = logging.getLogger("iceberg_maintenance")

FACT_TABLES = [
    "lakehouse.bronze.core_txn_account",
    "lakehouse.bronze.core_card_txn",
    "lakehouse.bronze.core_online_transaction",
    "lakehouse.silver.fact_txn_account",
    "lakehouse.silver.fact_card_txn",
    "lakehouse.silver.fact_crm_interaction",
    "lakehouse.silver.fact_online_transaction",
    "lakehouse.silver.fact_loan_payment",
    "lakehouse.silver.fact_support_ticket",
]

MART_TABLES = [
    "lakehouse.gold.aml_monitoring",
    "lakehouse.gold.campaign_target",
    "lakehouse.gold.churn_prediction",
    "lakehouse.gold.cross_sell_segment",
    "lakehouse.gold.customer_balance_summary",
    "lakehouse.gold.customer_card_summary",
    "lakehouse.gold.customer_loan_summary",
    "lakehouse.gold.customer_product_summary",
    "lakehouse.gold.customer_transaction_summary",
    "lakehouse.gold.fraud_risk_txn",
    "lakehouse.gold.loan_delinquency",
    "lakehouse.gold.loan_portfolio_risk",
    "lakehouse.gold.mart_branch_monthly_summary",
    "lakehouse.gold.mart_customer_360",
    "lakehouse.gold.mart_merchant_360",
    "lakehouse.gold.mart_merchant_daily_summary",
    "lakehouse.gold.mart_merchant_ranking",
    "lakehouse.gold.mart_region_monthly_summary",
    "lakehouse.gold.rfm_segment",
]
DIM_TABLES = [
    "lakehouse.bronze.core_account",
    "lakehouse.bronze.core_aml_alert",
    "lakehouse.bronze.core_aml_customer_risk",
    "lakehouse.bronze.core_aml_rule",
    "lakehouse.bronze.core_branch",
    "lakehouse.bronze.core_card",
    "lakehouse.bronze.core_crm_interaction",
    "lakehouse.bronze.core_customer",
    "lakehouse.bronze.core_deposit",
    "lakehouse.bronze.core_device",
    "lakehouse.bronze.core_employee",
    "lakehouse.bronze.core_loan",
    "lakehouse.bronze.core_loan_payment",
    "lakehouse.bronze.core_location",
    "lakehouse.bronze.core_mcc_code",
    "lakehouse.bronze.core_merchant",
    "lakehouse.bronze.core_product",
    "lakehouse.bronze.core_standing_order",
    "lakehouse.bronze.core_store",
    "lakehouse.bronze.core_support_ticket",
    "lakehouse.silver.dim_account",
    "lakehouse.silver.dim_branch",
    "lakehouse.silver.dim_card",
    "lakehouse.silver.dim_customer",
    "lakehouse.silver.dim_deposit",
    "lakehouse.silver.dim_device",
    "lakehouse.silver.dim_employee",
    "lakehouse.silver.dim_loan",
    "lakehouse.silver.dim_location",
    "lakehouse.silver.dim_merchant",
    "lakehouse.silver.dim_product",
    "lakehouse.silver.dim_store",
]


def identifier(table):
    if not re.fullmatch(r"lakehouse\.(bronze|silver|gold|serving)\.[a-z0-9_]+", table):
        raise ValueError(f"Invalid Iceberg table {table}")
    return table.split(".", 1)[1]


def managed(table):
    name = identifier(table).split(".")[1]
    return not name.startswith(("soak24_", "tmp_")) and not name.endswith(("_replay", "__dbt_tmp", "__dbt_backup"))


# Keep parallel scan tasks on the single-node Trino risk dashboard. The
# sort is bounded to the measured table and its local size range.
RISK_TABLE = "lakehouse.serving.fraud_risk_txn_current"
SCAN_TARGET = 12 * 1024**2


ONLINE_TABLES = {
    "lakehouse.bronze.online_transaction_cdc": "__kafka_offset",
    "lakehouse.silver.fact_online_transaction_current": "transaction_id",
}


def sort_for_trino(spark, table):
    key = "txn_id" if table == RISK_TABLE else ONLINE_TABLES[table]
    name = identifier(table)
    return spark.sql(f"""
        CALL lakehouse.system.rewrite_data_files(
            table => '{name}', strategy => 'sort', sort_order => '{key} ASC NULLS LAST',
            options => map('rewrite-all','true','target-file-size-bytes','{SCAN_TARGET}',
                           'max-concurrent-file-group-rewrites','1')
        )
    """).collect()


def rewrite_data_files(spark, table):
    name = identifier(table)
    return spark.sql(f"""
        CALL lakehouse.system.rewrite_data_files(
            table => '{name}', strategy => 'binpack',
            options => map(
                'min-input-files','2',
                'max-concurrent-file-group-rewrites','1',
                'target-file-size-bytes','134217728'
            )
        )
    """).collect()


def rewrite_manifests(spark, table):
    name = identifier(table)
    return spark.sql(f"CALL lakehouse.system.rewrite_manifests(table => '{name}', use_caching => false)").collect()


def cutoff(days):
    # Explicit UTC for the Spark timestamp literal, independent of host timezone.
    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S+00:00")


def expire_snapshots(spark, table, retain_days=7, min_snapshots=3):
    if retain_days < 7 or min_snapshots < 3:
        raise ValueError("Retain at least seven days and three snapshots")
    name = identifier(table)
    if table.endswith("_cdc") or name.startswith("serving."):
        raise ValueError("Check CDC watermarks and serving rollback requirements separately")
    return spark.sql(f"""
        CALL lakehouse.system.expire_snapshots(
            table => '{name}', older_than => TIMESTAMP '{cutoff(retain_days)}',
            retain_last => {int(min_snapshots)}
        )
    """).collect()


def remove_orphan_files(spark, table, older_than_days=7, *, dry_run=True):
    if older_than_days < 7:
        raise ValueError("Orphan files require a seven-day grace period")
    name = identifier(table)
    return spark.sql(f"""
        CALL lakehouse.system.remove_orphan_files(
            table => '{name}', older_than => TIMESTAMP '{cutoff(older_than_days)}',
            dry_run => {str(dry_run).lower()}
        )
    """).count()


def run_maintenance(spark, tables, mode, *, delete_orphans=False):
    errors = []
    for table in dict.fromkeys(tables):
        try:
            if mode == "full":
                rewrite_data_files(spark, table)
                rewrite_manifests(spark, table)
            if mode in ("full", "expire_only"):
                expire_snapshots(spark, table)
            if mode in ("full", "orphans"):
                count = remove_orphan_files(spark, table, dry_run=not delete_orphans)
                logger.info("Orphans %s count=%d dry_run=%s", table, count, not delete_orphans)
        except Exception:
            logger.exception("Maintenance FAILED for %s", table)
            errors.append(table)
    if errors:
        raise RuntimeError(f"Maintenance failed for tables: {errors}")


def optimize(spark, rows, *, risk_lookup=False):
    for row in rows:
        table = row["table"]
        if not managed(table):
            continue
        sized = 32 * 1024**2 <= row.get("bytes", 0) <= 320 * 1024**2
        risk = sized and table == RISK_TABLE
        online = sized and table in ONLINE_TABLES
        sort = (online or (risk_lookup and risk)) and not 6 <= row["data_files"] <= 48
        if sort:
            logger.info("Sort %s %s", table, sort_for_trino(spark, table))
        elif row["candidates"] and not online and (not risk or row["data_files"] > 48):
            logger.info("Compact %s %s", table, rewrite_data_files(spark, table))
        if row["manifests"] >= 5 or sort:
            logger.info("Repack manifests %s %s", table, rewrite_manifests(spark, table))


def parse_arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=["fact", "mart", "dim", "all"], default="all")
    parser.add_argument(
        "--mode", choices=["full", "expire_only", "orphans", "inventory", "optimize"], default="optimize"
    )
    parser.add_argument("--output", default="/var/run/iceberg/inventory.json")
    parser.add_argument("--table", action="append", help="Explicit allowlist for cleanup")
    parser.add_argument("--delete-orphans", action="store_true")
    parser.add_argument(
        "--risk-lookup", action="store_true", help="Sort the local fraud table for transaction ID range queries"
    )
    args = parser.parse_args()
    if args.risk_lookup and (args.mode != "optimize" or args.target != "all"):
        parser.error("--risk-lookup requires --mode optimize --target all")
    cleanup = args.mode in ("full", "expire_only", "orphans")
    if cleanup and (not args.table or args.target != "all"):
        parser.error("Cleanup requires explicit --table entries without a group")
    if not cleanup and args.table:
        parser.error("--table applies only to cleanup modes")
    if args.delete_orphans and args.mode != "orphans":
        parser.error("Run --mode orphans first, then explicitly request deletion")
    for t in args.table or []:
        if not managed(t) or t.endswith("_cdc") or t.startswith("lakehouse.serving."):
            parser.error(f"Protected table {t}")
    return args


def main():
    from iceberg_inventory import inventory

    logging.basicConfig(level=logging.INFO)
    args = parse_arguments()
    spark = get_spark_session("iceberg_maintenance")
    try:
        if args.table:
            run_maintenance(spark, args.table, args.mode, delete_orphans=args.delete_orphans)
            return
        if args.mode == "optimize":
            rows = inventory(spark, args.output + ".before")
            if args.target != "all":
                rows = [
                    r
                    for r in rows
                    if r["table"] in {"fact": FACT_TABLES, "dim": DIM_TABLES, "mart": MART_TABLES}[args.target]
                ]
            optimize(spark, rows, risk_lookup=args.risk_lookup)
        inventory(spark, args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
