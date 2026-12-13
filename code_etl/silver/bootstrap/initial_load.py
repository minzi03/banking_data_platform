"""
Silver Bootstrap Job — Initial Load
====================================
Chạy tất cả Silver jobs (SCD1, SCD2, Fact) theo thứ tự dependency:
  1. Dimensions (SCD2: branch, product; SCD1: employee, card, device, location, deposit, loan)
  2. Dimensions SCD2 (customer, account)
  3. Facts (txn_account, card_txn, crm_interaction, online_transaction, support_ticket)

Thứ tự quan trọng: Facts join với Dimensions → Dimensions phải có data trước.

Usage:
  spark-submit \\
    --master spark://spark-master:7077 \\
    code_etl/silver/bootstrap/initial_load.py \\
    --cob_dt 2025-01-01 [--in-process]

--in-process: mọi job chạy trong CHÍNH app này (mỗi job một session con) thay vì một
spark-submit mỗi job — bỏ ~18 s khởi động mỗi job. Xem code_etl/shared/spark/in_process.py.
"""

import argparse
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent / "shared"))

import yaml  # noqa: E402
from utils.business_window import BOOTSTRAP_FROM, load_window  # noqa: E402
from utils.logger import get_logger

# Thứ tự chạy Silver jobs (dependency-ordered)
SILVER_JOB_ORDER = [
    # === Phase 1: Dimensions (no dependency) — branch/product là SCD2 ===
    {
        "name": "dim_branch",
        "type": "scd_type2",
        "config": "code_etl/silver/dims/dim_branch.yml",
    },
    {
        "name": "dim_product",
        "type": "scd_type2",
        "config": "code_etl/silver/dims/dim_product.yml",
    },
    {
        "name": "dim_employee",
        "type": "scd_type1",
        "config": "code_etl/silver/dims/dim_employee.yml",
    },
    {
        "name": "dim_card",
        "type": "scd_type1",
        "config": "code_etl/silver/dims/dim_card.yml",
    },
    {
        "name": "dim_device",
        "type": "scd_type1",
        "config": "code_etl/silver/dims/dim_device.yml",
    },
    {
        "name": "dim_location",
        "type": "scd_type1",
        "config": "code_etl/silver/dims/dim_location.yml",
    },
    {
        "name": "dim_deposit",
        "type": "scd_type1",
        "config": "code_etl/silver/dims/dim_deposit.yml",
    },
    {
        "name": "dim_loan",
        "type": "scd_type1",
        "config": "code_etl/silver/dims/dim_loan.yml",
    },
    # === Phase 2: Dimensions SCD2 (no dependency on other dims) ===
    {
        "name": "dim_customer",
        "type": "scd_type2",
        "config": "code_etl/silver/dims/dim_customer.yml",
    },
    {
        "name": "dim_account",
        "type": "scd_type2",
        "config": "code_etl/silver/dims/dim_account.yml",
    },
    {
        # Merchant directory (SCD2) cho Merchant QR/POS acquiring (khoá new2).
        # Nguồn bronze.core_merchant, không phụ thuộc dim nào khác.
        "name": "dim_merchant",
        "type": "scd_type2",
        "config": "code_etl/silver/dims/dim_merchant.yml",
    },
    {
        # Cửa hàng/điểm bán (SCD2) — đề bài yêu cầu SCD2 cho "merchant VÀ cửa
        # hàng" (khoá new2 §2.2). Nguồn bronze.core_store.
        "name": "dim_store",
        "type": "scd_type2",
        "config": "code_etl/silver/dims/dim_store.yml",
    },
    # === Phase 3: Facts (depend on dimensions) ===
    {
        "name": "fact_txn_account",
        "type": "fact_txn",
        "config": "code_etl/silver/facts/fact_txn_account.yml",
        "depends_on": ["dim_account", "dim_customer"],
    },
    {
        "name": "fact_card_txn",
        "type": "fact_txn",
        "config": "code_etl/silver/facts/fact_card_txn.yml",
        "depends_on": ["dim_customer"],
    },
    {
        "name": "fact_crm_interaction",
        "type": "fact_txn",
        "config": "code_etl/silver/facts/fact_crm_interaction.yml",
        "depends_on": ["dim_customer"],
    },
    {
        "name": "fact_online_transaction",
        "type": "fact_txn",
        "config": "code_etl/silver/facts/fact_online_transaction.yml",
        "depends_on": ["dim_customer"],
    },
    {
        "name": "fact_support_ticket",
        "type": "fact_txn",
        "config": "code_etl/silver/facts/fact_support_ticket.yml",
        "depends_on": ["dim_customer"],
    },
    {
        # Gold mart_customer_360 / customer_loan_summary / loan_portfolio_risk
        # khai báo require_snapshots: silver.fact_loan_payment, nên bảng này
        # bắt buộc phải có partition cob_dt trước khi Gold chạy. Thiếu nó thì
        # assert_source_snapshots dừng Gold — đúng như thiết kế, nhưng bootstrap
        # từng không chạy nó (Airflow DAG thì có), tạo ra lệch giữa hai entrypoint.
        "name": "fact_loan_payment",
        "type": "fact_txn",
        "config": "code_etl/silver/facts/fact_loan_payment.yml",
        "depends_on": ["dim_loan", "dim_customer"],
    },
]

# Map job type → Python module path
JOB_TYPE_MAP = {
    "scd_type1": "code_etl.silver.base_job.scd_type1",
    "scd_type2": "code_etl.silver.base_job.scd_type2",
    "fact_txn": "code_etl.silver.base_job.fact_txn",
}

# Hàm job mà main() của mỗi module gọi — dùng cho --in-process.
IN_PROCESS_RUNNER = {
    "scd_type1": "run_scd_type1",
    "scd_type2": "run_scd_type2",
    "fact_txn": "run_fact_txn",
}
BASE_JOB_DIR = Path(__file__).resolve().parent.parent / "base_job"


def parse_arguments():
    parser = argparse.ArgumentParser(description="Silver Bootstrap Initial Load")
    parser.add_argument("--cob_dt", required=True, help="Business date YYYY-MM-DD")
    parser.add_argument("--spark_submit", default="/opt/spark/bin/spark-submit", help="Path to spark-submit command")
    parser.add_argument(
        "--in-process",
        action="store_true",
        help="chạy mọi job trong app này (một session con mỗi job) thay vì spark-submit từng job",
    )
    parser.add_argument("--backfill_from", default=BOOTSTRAP_FROM, help="Inclusive start for incremental facts only")
    args = parser.parse_args()
    load_window(args.cob_dt, args.backfill_from)
    return args


def is_incremental(job_def: dict) -> bool:
    """Fact có job.incremental (ADR-0018): bootstrap ghi mọi partition ngày nghiệp vụ."""
    config = yaml.safe_load(Path(job_def["config"]).read_text(encoding="utf-8"))
    return bool((config.get("job") or {}).get("incremental"))


def run_silver_job_in_process(job_def: dict, cob_dt: str, spark, logger) -> bool:
    """Chạy một job Silver trên session con của app hiện tại (--in-process)."""
    from spark.in_process import load_job_module, run_job_in_process

    logger.info(f"Running: {job_def['name']} ({job_def['type']}, in-process)")
    module = load_job_module(BASE_JOB_DIR / f"{job_def['type']}.py")
    ok = run_job_in_process(
        spark,
        module,
        IN_PROCESS_RUNNER[job_def["type"]],
        job_def["config"],
        cob_dt,
        logger,
        runner_kwargs={"backfill_from": job_def["backfill_from"]} if is_incremental(job_def) else None,
    )
    if ok:
        logger.info(f"  ✓ {job_def['name']} completed successfully")
    return ok


def run_silver_job(job_def: dict, cob_dt: str, spark_submit: str, logger) -> bool:
    """Run a single Silver job via spark-submit."""
    name = job_def["name"]
    job_type = job_def["type"]
    config_path = job_def["config"]
    module = JOB_TYPE_MAP[job_type]  # noqa: F841

    cmd = [
        spark_submit,
        "--master",
        "spark://spark-master:7077",
        "--deploy-mode",
        "client",
        "--conf",
        "spark.driver.memory=512m",
        "--conf",
        "spark.executor.memory=768m",
        f"code_etl/silver/base_job/{job_type}.py",
        "--config",
        config_path,
        "--cob_dt",
        cob_dt,
    ]
    if is_incremental(job_def):
        cmd += ["--backfill_from", job_def["backfill_from"]]

    logger.info(f"Running: {name} ({job_type})")
    logger.info(f"  Config: {config_path}")

    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=600, check=False)
        if result.returncode == 0:
            logger.info(f"  ✓ {name} completed successfully")
            return True
        else:
            logger.error(f"  ✗ {name} FAILED (exit code {result.returncode})")
            logger.error(f"  stderr: {result.stderr[-500:]}")
            return False
    except subprocess.TimeoutExpired:
        logger.error(f"  ✗ {name} TIMEOUT (600s)")
        return False
    except Exception as e:
        logger.error(f"  ✗ {name} ERROR: {e}")
        return False


def main():
    args = parse_arguments()
    logger = get_logger(__name__)

    logger.info("=" * 60)
    logger.info("SILVER BOOTSTRAP — INITIAL LOAD")
    logger.info(f"Business Date: {args.cob_dt}")
    logger.info("=" * 60)

    results = {"success": [], "failed": []}

    spark = None
    if args.in_process:
        from spark.spark_session import get_spark_session

        spark = get_spark_session("silver-bootstrap-in-process")

    for spec in SILVER_JOB_ORDER:
        job_def = {**spec, "backfill_from": args.backfill_from}
        if spark is not None:
            success = run_silver_job_in_process(job_def, args.cob_dt, spark, logger)
        else:
            success = run_silver_job(job_def, args.cob_dt, args.spark_submit, logger)
        if success:
            results["success"].append(job_def["name"])
        else:
            results["failed"].append(job_def["name"])
            # Stop if a dimension fails (facts depend on it)
            if job_def["type"] != "fact_txn":
                logger.error(f"Stopping: dimension {job_def['name']} failed")
                break

    # Summary
    logger.info("=" * 60)
    logger.info("LOAD SUMMARY")
    logger.info("=" * 60)

    for name in results["success"]:
        logger.info(f"  ✓ {name}")

    if results["failed"]:
        logger.info("")
        for name in results["failed"]:
            logger.info(f"  ✗ {name}")

    logger.info("")
    logger.info(f"Total: {len(results['success'])}/{len(SILVER_JOB_ORDER)} jobs succeeded")
    logger.info(f"Failed: {len(results['failed'])}")

    if spark is not None:
        spark.stop()

    if results["failed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
