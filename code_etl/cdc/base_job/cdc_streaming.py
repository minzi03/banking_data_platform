"""
Spark Structured Streaming Job for CDC — Banking Data Platform

Reads CDC events from Kafka (produced by Debezium) and writes to Iceberg Bronze tables.

Usage:
    spark-submit --master spark://spark-master:7077 \
        cdc_streaming.py \
        --config /path/to/config.yml \
        --kafka_bootstrap kafka:9092
"""

import argparse

import yaml
from pyspark.sql import SparkSession


def create_spark_session() -> SparkSession:
    """Create SparkSession with Iceberg REST catalog configuration."""
    return (
        SparkSession.builder.appName("CDC_Streaming")
        # All CDC tables are qualified. Avoid opening a REST catalog for optimizer-only sessions.
        .config("spark.sql.defaultCatalog", "spark_catalog")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
        .config("spark.sql.catalog.lakehouse.warehouse", "s3a://lakehouse/lakehouse")
        .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000")
        # Credential S3A/S3FileIO: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY từ env
        # (spark-defaults.conf), không viết cứng ở đây.
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .getOrCreate()
    )


def process_cdc_batch(batch_df, batch_id: int, target_table: str, config: dict, spark: SparkSession):
    """
    Process each micro-batch of CDC events and write to Iceberg.

    DLQ-enabled: valid events → Bronze, invalid events → cdc_dead_letter.
    The micro-batch never fails due to individual bad events.

    Args:
        batch_df: DataFrame containing CDC events from Kafka
        batch_id: Micro-batch ID
        target_table: Full Iceberg table name (e.g., bronze.core_account_cdc)
        config: YAML configuration
        spark: SparkSession for DDL operations
    """
    # Multiple actions (validation, counts, Bronze, DLQ and enrichment) must
    # consume a stateful stream only once per micro-batch.
    from cdc_dlq import parse_events

    batch_df = parse_events(batch_df, config, batch_id)
    batch_df.persist()
    try:
        _write_batch(batch_df, batch_id, target_table, config, spark)
    finally:
        batch_df.unpersist()


def _write_batch(batch_df, batch_id: int, target_table: str, config: dict, spark: SparkSession):
    # Import DLQ module
    from cdc_dlq import (
        split_events,
        write_invalid_to_dlq,
        write_valid_to_bronze,
    )

    # Validate and split into valid / invalid
    valid_df, dlq_df = split_events(batch_df, config, batch_id)

    # Write valid events to Bronze
    valid_count = write_valid_to_bronze(valid_df, target_table, batch_id)

    # Write invalid events to DLQ
    invalid_count = write_invalid_to_dlq(dlq_df, batch_id)

    # Static dimension join (khoá new2 §4.3) — TUỲ CHỌN, chỉ khi config khai
    # `enrichment`. Đọc lại Silver dim mỗi micro-batch; ghi bảng enriched riêng,
    # KHÔNG đụng Bronze (Bronze phải giữ raw).
    enrichment = config.get("enrichment")
    if enrichment:
        from stream_enrichment import enrich_batch, write_enrichment

        try:
            enriched = enrich_batch(spark, valid_df, enrichment["joins"], batch_id)
            write_enrichment(spark, enriched, enrichment["target_table"], batch_id)
        except Exception as exc:  # noqa: BLE001
            # Enrichment lỗi KHÔNG được làm mất event đã vào Bronze (đã ghi ở trên).
            print(f"[Batch {batch_id}] ⚠ enrichment failed (Bronze intact): {exc}")

    if invalid_count > 0:
        from stream_progress import record_invalid

        record_invalid(config["kafka"]["topic"], invalid_count)
        print(f"[Batch {batch_id}] ⚠ DLQ: {invalid_count} invalid events routed to cdc_dead_letter")
        print(f"[Batch {batch_id}] Batch completed: {valid_count} valid → Bronze, {invalid_count} invalid → DLQ")
    else:
        print(f"[Batch {batch_id}] Batch completed: {valid_count} valid → Bronze, 0 invalid")


def load_config(config_path: str) -> dict:
    """Load YAML configuration file."""
    with open(config_path) as f:
        return yaml.safe_load(f)


def start_query(spark, config, kafka_bootstrap, offsets, *, available_now=False):
    from cdc_dlq import ensure_kafka_coordinate_columns

    kafka_topic = config["kafka"]["topic"]
    target_table = f"{config['target']['catalog']}.{config['target']['schema']}.{config['target']['table']}"
    checkpoint_location = config["kafka"]["checkpoint_location"]
    trigger_interval = config["kafka"].get("trigger_interval", "30 seconds")
    starting_offsets = offsets or config["kafka"].get("starting_offsets", "latest")

    print("Starting CDC Streaming Job")
    print(f"  Kafka Topic: {kafka_topic}")
    print(f"  Target Table: {target_table}")
    print(f"  Checkpoint: {checkpoint_location}")
    print(f"  Trigger: {trigger_interval}")
    print(f"  Starting Offsets: {starting_offsets}")

    # Bảng Bronze CDC tạo trước 2026-09-30 chưa có cột toạ độ Kafka (ADR-0010).
    added = ensure_kafka_coordinate_columns(spark, target_table)
    if added:
        print(f"  Added Kafka coordinate columns to {target_table}: {added}")

    # Read from Kafka
    stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .option("minPartitions", config["kafka"].get("min_partitions", 1))
        .option("maxOffsetsPerTrigger", config["kafka"].get("max_offsets_per_trigger", 100000))
        .load()
    )

    # ── Event-time watermark + dedup (khoá new2 §4.3) ────────────────────
    # Debezium bảo đảm at-least-once; replay (rebalance/restart/retry) sẽ ghi
    # trùng vào Bronze append-only. Watermark đặt TRƯỚC dedup để state dedup
    # bị chặn — nếu đảo, job chết vì hết bộ nhớ sau vài ngày.
    dedup_cfg = config.get("dedup")
    if dedup_cfg:
        from stream_dedup import apply_watermark_and_dedup

        stream_df = apply_watermark_and_dedup(
            stream_df,
            dedup_cfg,
            target_primary_key=config["target"].get("primary_key"),
        )
        print(
            f"  Watermark: {dedup_cfg.get('watermark_delay')} · dedup by {dedup_cfg.get('keys') or config['target'].get('primary_key')}"
        )

    # Write stream with foreachBatch
    trigger = {"availableNow": True} if available_now else {"processingTime": trigger_interval}
    query = (
        stream_df.writeStream.foreachBatch(lambda df, id: process_cdc_batch(df, id, target_table, config, spark))
        .option("checkpointLocation", checkpoint_location)
        .trigger(**trigger)
        .queryName(f"cdc_{kafka_topic.replace('.', '_')}")
        .start()
    )

    print(f"Streaming query started: {query.id}")
    return query


def main():
    from cdc_dlq import ensure_dlq_table

    parser = argparse.ArgumentParser(description="CDC Streaming Job")
    parser.add_argument("--config", action="append", required=True, help="Repeat for concurrent queries")
    parser.add_argument("--kafka_bootstrap", default="kafka:9092")
    parser.add_argument("--starting_offsets", default=None)
    parser.add_argument("--require-checkpoint", action="store_true", help="Require committed offsets for every source")
    parser.add_argument("--progress-dir", help="Atomic status directory for this continuous driver")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--available-now", action="store_true", help="Drain each stream to its initial end offsets and exit"
    )
    mode.add_argument("--trigger", help="Override the configured processing interval, e.g. '5 seconds'")
    args = parser.parse_args()
    configs = [load_config(path) for path in args.config]
    if args.progress_dir and args.available_now:
        parser.error("--progress-dir requires a continuous driver")
    if args.trigger:
        for cfg in configs:
            cfg["kafka"]["trigger_interval"] = args.trigger
    checkpoints = [cfg["kafka"]["checkpoint_location"] for cfg in configs]
    if len(checkpoints) != len(set(checkpoints)):
        parser.error("Each stream requires its own checkpoint location")
    spark = create_spark_session()
    queries = []
    try:
        if args.require_checkpoint:
            from checkpoint_guard import require_checkpoint

            for cfg in configs:
                require_checkpoint(spark, cfg["kafka"])
        ensure_dlq_table(spark)
        for config in configs:
            queries.append(
                start_query(
                    spark, config, args.kafka_bootstrap, args.starting_offsets, available_now=args.available_now
                )
            )
        if args.available_now:
            # Each source finishes independently, including empty topics.
            for query in queries:
                query.awaitTermination()
        elif args.progress_dir:
            from stream_progress import publish

            while True:
                publish(args.progress_dir, queries)
                if spark.streams.awaitAnyTermination(10):
                    break
        else:
            spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        try:
            if args.progress_dir and queries:
                from stream_progress import publish

                publish(args.progress_dir, queries)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
