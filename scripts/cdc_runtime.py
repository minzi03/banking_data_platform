"""Run the main CDC queries together, with Docker owning driver restarts."""

import json
import os
import sys
import time
from pathlib import Path

import yaml

STATUS = Path("/var/run/cdc-progress/main_seven/status.json")
CONFIGS = sorted(Path("code_etl/cdc/config").glob("cdc_*.yml"))


def expected_queries(paths):
    topics = [yaml.safe_load(path.read_text(encoding="utf8"))["kafka"]["topic"] for path in paths]
    names = {"cdc_" + topic.replace(".", "_") for topic in topics}
    if len(names) != 7 or len(topics) != 7:
        raise ValueError("Expected seven distinct main CDC queries")
    return names


def healthy(status, names, now):
    queries = status["queries"]
    return (
        0 <= now - status["time"] <= 60
        and len(queries) == len(names)
        and {q["name"] for q in queries if q["active"] is True and q["run_id"]} == names
    )


def main():
    names = expected_queries(CONFIGS)
    if sys.argv[1:] == ["--health"]:
        return 0 if healthy(json.loads(STATUS.read_text()), names, time.time()) else 1
    if sys.argv[1:]:
        raise SystemExit("Usage: cdc_runtime.py [--health]")
    # A previous driver may have died before publishing its final inactive status.
    STATUS.unlink(missing_ok=True)
    spark = "/opt/spark/bin/spark-submit"
    args = [
        spark,
        "--master",
        "local[3]",
        "--name",
        "cdc_main_seven",
        "--driver-memory",
        "1800m",
        "--conf",
        "spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=4",
        "--conf",
        "spark.scheduler.mode=FAIR",
        "code_etl/cdc/base_job/cdc_streaming.py",
        "--kafka_bootstrap",
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "--require-checkpoint",
        "--progress-dir",
        str(STATUS.parent),
    ]
    for path in CONFIGS:
        args.extend(["--config", str(path)])
    os.execv(spark, args)


if __name__ == "__main__":
    sys.exit(main())
