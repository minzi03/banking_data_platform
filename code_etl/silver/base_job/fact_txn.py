"""
Job Fact Table dùng chung cho tầng Silver.
Được điều khiển bằng file YAML (metadata-driven).

Chiến lược ghi: overwritePartitions — chỉ ghi đè đúng partition của ngày cob_dt,
các partition ngày khác không bị ảnh hưởng (partition-safe).
SQL trong YAML phải filter theo cob_dt để đảm bảo chỉ lấy data của ngày đó.

Đây là job chạy hàng ngày trên production — bảng đích phải đã tồn tại.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent / "shared"))
sys.path.insert(0, str(Path(__file__).parent))

from common_utils import get_target_table, load_source_df, parse_arguments
from spark.iceberg_utils import create_iceberg_table_if_not_exists, overwrite_partitions, table_exists
from spark.spark_session import get_spark_session
from utils.logger import get_logger
from utils.yaml_loader import load_config


def validate_config(config: dict):
    """
    Kiểm tra file YAML có đủ các section bắt buộc không.
    Job Fact cần: job, source, target, business_key, sql.
    """
    for field in ["job", "source", "target", "business_key", "sql"]:
        if field not in config:
            raise ValueError(f"Thiếu section bắt buộc trong config: {field}")
    if config["job"]["type"] != "fact_txn":
        raise ValueError(f"Sai loại job, mong đợi job.type=fact_txn, nhận được: {config['job']['type']}")


def run_fact_txn(spark, config: dict, cob_dt: str, logger, backfill_from: str | None = None):
    """
    Thực thi job Fact Table: chạy SQL transform rồi ghi đè partition ngày cob_dt.

    Dùng overwritePartitions thay vì overwrite toàn bảng để:
    - Chỉ xóa và ghi lại partition của ngày cob_dt
    - Các ngày khác trong bảng không bị mất dữ liệu
    - An toàn khi chạy lại (idempotent)
    """
    target = get_target_table(config)

    fact_df = load_source_df(spark, config, cob_dt, backfill_from)

    # Create the target explicitly before writing. Iceberg's V2 writer cannot
    # resolve a missing table for overwritePartitions() by itself.
    if not table_exists(spark, target):
        logger.warning(f"Target table {target} does not exist; creating from result schema")
        create_iceberg_table_if_not_exists(fact_df, target, logger)

    logger.info(f"Đang ghi vào {target} bằng overwritePartitions (an toàn theo partition)")
    overwrite_partitions(fact_df, target, group_by_date=bool(backfill_from))
    logger.info("Ghi Fact table hoàn tất")


def main():
    """Điểm vào của chương trình: parse args → validate config → chạy job → dọn dẹp."""
    args = parse_arguments("Silver Fact Table Job")
    logger = get_logger(__name__)
    config = load_config(args.config)
    validate_config(config)
    spark = None
    try:
        spark = get_spark_session(app_name=f"silver-fact-{config['target']['table']}")
        run_fact_txn(spark, config, args.cob_dt, logger, backfill_from=args.backfill_from or None)
    except Exception:
        logger.exception("Job Fact table thất bại")
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
