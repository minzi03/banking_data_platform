"""Run a bounded group of same-layer YAML jobs with one SparkContext."""

import argparse
import importlib
import json
import sys
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RUNNERS = {"silver": {"scd_type1", "scd_type2", "fact_txn"}, "gold": {"gold_job"}}


def validate_plan(layer, items, root=ROOT):
    if layer not in RUNNERS or not items:
        raise ValueError("Empty or invalid layer")
    base = (root / layer).resolve()
    plan = []
    seen = set()
    for item in items:
        module, _, relative = item.partition(":")
        path = (base / relative).resolve()
        if module not in RUNNERS[layer] or not path.is_relative_to(base) or path.suffix != ".yml" or path in seen:
            raise ValueError("Unexpected batch member: " + item)
        seen.add(path)
        plan.append((module, path))
    return plan


def execute(spark, prepared, day, backfill, logger, run_job):
    sc = spark.sparkContext
    for module, path, config in prepared:
        target = config["target"]["table"]
        kwargs = {}
        if module.__name__ == "fact_txn" and config["job"].get("incremental"):
            kwargs["backfill_from"] = backfill
        start = time.monotonic()
        sc.setJobGroup(target, "Build " + target)
        try:
            if not run_job(spark, module, "run_" + module.__name__, str(path), day, logger, runner_kwargs=kwargs):
                raise RuntimeError("Batch stopped at " + target)
            print(
                "BATCH_JOB "
                + json.dumps(
                    dict(target=target, application=sc.applicationId, seconds=round(time.monotonic() - start, 3))
                ),
                flush=True,
            )
        finally:
            sc.setLocalProperty("spark.jobGroup.id", None)
            sc.setLocalProperty("spark.job.description", None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layer", choices=sorted(RUNNERS), required=True)
    parser.add_argument("--cob_dt", type=date.fromisoformat, required=True)
    parser.add_argument("--backfill_from", type=date.fromisoformat)
    parser.add_argument("--jobs", nargs="+", required=True)
    args = parser.parse_args()
    plan = validate_plan(args.layer, args.jobs)
    sys.path[:0] = [str(ROOT / args.layer / "base_job"), str(ROOT / "shared")]
    from spark.in_process import run_job_in_process
    from spark.spark_session import get_spark_session
    from utils.logger import get_logger
    from utils.yaml_loader import load_config

    prepared = []
    for name, path in plan:
        module = importlib.import_module(name)
        config = load_config(str(path))
        module.validate_config(config)
        prepared.append((module, path, config))
    spark = get_spark_session("batch-" + args.layer + "-" + plan[0][1].stem)
    try:
        execute(
            spark,
            prepared,
            args.cob_dt.isoformat(),
            args.backfill_from.isoformat() if args.backfill_from else None,
            get_logger(__name__),
            run_job_in_process,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
