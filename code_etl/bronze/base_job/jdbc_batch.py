"""One driver per JDBC domain. Only the source SQL controls the business window."""

import json
import sys
import time
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def prepare(config, day, first):
    if config["load"]["strategy"] != "incremental":
        return None
    source = config["source"]
    # Bound the per-cursor memory when multiple domains run at once.
    source["fetchsize"] = min(source.get("fetchsize", 10000), 10000)
    if first:
        start, end = date.fromisoformat(first), date.fromisoformat(day)
        if start > end:
            raise ValueError("Backfill starts after the business date")
        if start < end and "jdbc_partition" not in source:
            source["jdbc_partition"] = dict(
                partition_column="cob_dt",
                lower_bound=first,
                upper_bound=(end + timedelta(days=1)).isoformat(),
                num_partitions=2,
            )
    return first


def main():
    sys.path.insert(0, str(ROOT / "base_job"))
    import ingestion_jdbc as jdbc

    args = jdbc.parse_arguments(batch=True)
    logger = jdbc.get_logger(__name__)
    plan = {}
    for path in sorted((ROOT / args.domain).glob("*.yml")):
        config = jdbc.load_config(str(path))
        jdbc.validate_config(config)
        table = config["target"]["table"]
        if table in plan:
            raise ValueError("Duplicate target " + table)
        plan[table] = config, prepare(config, args.cob_dt, args.backfill_from or None)
    if not plan:
        raise ValueError("Empty domain " + args.domain)
    spark = jdbc.get_spark_session("bronze-" + args.domain)
    try:
        for table, (config, first) in plan.items():
            before = time.monotonic()
            spark.sparkContext.setJobGroup(table, "Ingest " + table)
            jdbc.run_ingestion(
                spark,
                config,
                args.cob_dt,
                args.jdbc_url,
                args.db_user,
                args.db_password,
                args.fetchsize,
                logger,
                backfill_from=first,
            )
            print(
                "JDBC_JOB "
                + json.dumps(
                    dict(
                        target=table,
                        application=spark.sparkContext.applicationId,
                        seconds=round(time.monotonic() - before, 3),
                    )
                ),
                flush=True,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
