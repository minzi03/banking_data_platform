"""Verify the exact per-topic offset windows in the seven Bronze sinks after failover."""

import json
import sys
from pathlib import Path

import yaml


def check_window(offsets, end, count):
    if len(offsets) != count or set(offsets) != set(range(end - count, end)):
        raise ValueError("Missing or repeated Bronze Kafka offsets")


def main():
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root))
    from code_etl.cdc.base_job.cdc_streaming import create_spark_session

    ends = json.loads(sys.argv[1])
    count = int(sys.argv[2])
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        for path in sorted((root / "code_etl/cdc/config").glob("cdc_*.yml")):
            cfg = yaml.safe_load(path.read_text(encoding="utf8"))
            topic = cfg["kafka"]["topic"]
            end = ends.pop(topic)
            target = cfg["target"]
            table = ".".join(target[k] for k in ("catalog", "schema", "table"))
            offsets = (
                spark.table(table)
                .where(f"__kafka_partition=0 AND __kafka_offset >= {end - count}")
                .select("__kafka_offset")
                .collect()
            )
            print("Bronze window", topic, len(offsets), flush=True)
            check_window([r[0] for r in offsets], end, count)
        if ends:
            raise ValueError("Missing sink")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
