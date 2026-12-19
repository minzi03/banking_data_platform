"""Prepare or audit the two risk tables for an isolated 23M Airflow backfill."""

import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path

if __name__ == "__main__" and os.environ.get("BANK_RISK_WORKER"):
    sys.path.insert(0, "/opt/project")

from scripts.benchmark.customer_layout import DAY, TABLES, guard
from scripts.benchmark.parquet_groups import MIB, PROPERTY


def verify_files(files, small):
    if len(files) != 2 or sum(f[0] for f in files) != 12_084_000:
        raise ValueError("Unexpected Gold slice")
    if not all(rows > 0 and size > 0 and (groups > 1 if small else groups == 1) for rows, groups, size in files):
        raise ValueError("Unexpected physical row groups")
    return dict(files=files, bytes=sum(f[2] for f in files), groups=sum(f[1] for f in files))


def inspect_tables(spark, action):
    report = {}
    for name in TABLES:
        table = "lakehouse.gold." + name
        if action == "prepare":
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{PROPERTY}'='{16 * MIB}')")
        props = dict(spark.sql(f"SHOW TBLPROPERTIES {table}").collect())
        if props.get(PROPERTY, str(128 * MIB)) != str((128 if action == "baseline" else 16) * MIB):
            raise ValueError("Unexpected row group setting on " + table)
        if action != "prepare":
            rows = spark.sql(f"""SELECT record_count, size(split_offsets), file_size_in_bytes
                FROM {table}.files WHERE partition.cob_dt=DATE '{DAY}' AND content=0
                ORDER BY record_count""").collect()
            report[name] = verify_files([tuple(row) for row in rows], action == "small")
    return report


def worker(project, action):
    cg = Path("/sys/fs/cgroup")
    guard(project, int((cg / "memory.max").read_text()), int((cg / "memory.swap.max").read_text()))
    sys.path.insert(0, "/opt/project/code_etl/gold/base_job")
    import gold_job as gold

    spark = gold.get_spark_session("risk-backfill-" + action)
    try:
        report = inspect_tables(spark, action)
    finally:
        spark.stop()
    print(json.dumps(report), flush=True)


def write_seconds(lines, name):
    """Airflow log timestamps around clustered_write, including range shuffle and sort."""
    table = "lakehouse.gold." + name
    stamps = []
    for marker in (
        f"Đang ghi vào {table} bằng overwritePartitions",
        f"GOLD_CLUSTERED target={table} ranges=2 cob_dt={DAY}",
    ):
        matches = [line for line in lines if marker in line]
        if len(matches) != 1:
            raise ValueError("Missing or repeated write marker for " + table)
        stamp = matches[0].split("]", 1)[0].removeprefix("[")
        stamps.append(datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%S.%f%z"))
    seconds = (stamps[1] - stamps[0]).total_seconds()
    if seconds <= 0:
        raise ValueError("Invalid write duration")
    return seconds


def run(project, action):
    from scripts import airflow_ha as ha
    from scripts.benchmark import io_performance as io
    from scripts.dr_validate import require

    ha.target(project, "worker1")
    for volume in io.DATA:
        owner = ha.docker("volume", "inspect", "-f", '{{index .Labels "bank.io72"}}', project + "_" + volume)
        require(owner == project, "owned " + volume)
        service = project + "-" + volume.removesuffix("-data")
        mounts = json.loads(ha.docker("inspect", "-f", "{{json .Mounts}}", service))
        require(any(m.get("Name") == project + "_" + volume for m in mounts), "mounted " + volume)
    container = project + "-spark-worker-1"
    network = ha.docker("inspect", "-f", "{{.HostConfig.NetworkMode}}", container)
    require(
        network == project + "_isolated" and ha.docker("network", "inspect", "-f", "{{.Internal}}", network) == "true",
        "isolated network",
    )
    if action == "prepare":
        require(
            not ha.metadata(
                project, "select dag_id from dag_run where run_id='ha_base' or state in ('running','queued')"
            ),
            "fresh idle clone",
        )
    else:
        require(
            ha.metadata(
                project,
                "select count(*) from dag_run where run_id='ha_base' and dag_id='gold_all_dag' and state='success'",
            )
            == "1",
            "completed Gold",
        )
    output = ha.docker(
        "exec",
        "-w",
        "/opt/project",
        "-e",
        "BANK_RISK_WORKER=" + project,
        container,
        "/opt/spark/bin/spark-submit",
        "--master",
        "local[2]",
        "--driver-memory",
        "1536m",
        "--conf",
        "spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=3",
        "--conf",
        "spark.ui.enabled=false",
        "--conf",
        "spark.sql.defaultCatalog=spark_catalog",
        "/opt/project/scripts/benchmark/risk_backfill.py",
        action,
    )
    report = json.loads(output.splitlines()[-1])
    if action != "prepare":
        require(set(report) == set(TABLES), "both risk tables")
        lines = ha.docker(
            "exec",
            project + "-worker1",
            "sh",
            "-ec",
            "cd /opt/airflow/logs/dag_id=gold_all_dag/run_id=ha_base && "
            "grep -hE 'GOLD_CLUSTERED|bằng overwritePartitions' task_id=*.batch_*/attempt=1.log",
        ).splitlines()
        for name in TABLES:
            report[name]["write_seconds"] = write_seconds(lines, name)
        ha.atomic(ha.METRICS / f"{project}-risk-files.json", dict(day=DAY, action=action, **report))
    print(action, report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "baseline", "small"))
    lab = os.environ.get("BANK_RISK_WORKER")
    if lab:
        worker(lab, parser.parse_args().action)
    else:
        parser.add_argument("project")
        args = parser.parse_args()
        run(args.project, args.action)
