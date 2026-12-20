"""Phase 7.2 isolated Airflow comparison, stress backfill and retry drill."""

import argparse
import json
import tempfile
import time
from datetime import datetime
from pathlib import Path

from scripts import airflow_ha as ha
from scripts.benchmark import etl_performance as etl
from scripts.benchmark import etl_stress as stress
from scripts.disaster_recovery import docker, record, volume_names
from scripts.dr_stack import start
from scripts.dr_validate import require, spark, sql, verify_results

BASE = "ha_base"
FAULT = "ha_fault"
DATA = ("postgres-data", "minio-data")
OWNER = "bank.io72"


def clone(p):
    ha.project(p)
    require(not ha.inventory(p) and not any(v.startswith(p + "_") for v in volume_names()), "fresh stress lab")
    for name in DATA:
        source = "bankstress_" + name
        require(
            source in volume_names() and not docker("ps", "-q", "--filter", "volume=" + source), "offline " + source
        )
    for name in (*DATA, "sftp-upload", "spark-data", "iceberg-inventory", "airflow-logs", "cdc-progress"):
        dest = p + "_" + name
        docker("volume", "create", "--label", OWNER + "=" + p, dest)
        require(docker("volume", "inspect", "-f", '{{index .Labels "bank.io72"}}', dest) == p, "owned " + dest)
        if name in DATA:
            source = "bankstress_" + name
            docker(
                "run",
                "--rm",
                "--network",
                "none",
                "-v",
                source + ":/src:ro",
                "-v",
                dest + ":/dst",
                "postgres:15-alpine",
                "sh",
                "-ec",
                'test -z "$(ls -A /dst)" && cp -a /src/. /dst/',
            )
            require(not docker("ps", "-q", "--filter", "volume=" + source), "source remained offline")


def setup_stress(p, *, compact=False, serving_tuned=False, gold_tuned=False, summary_cache=False):
    ha.project(p)
    for name in (*DATA, "sftp-upload"):
        require(docker("volume", "inspect", "-f", '{{index .Labels "bank.io72"}}', p + "_" + name) == p, "owned copy")

    def configure(cfg):
        cfg["services"]["postgres"]["mem_limit"] = 1600 * 1024**2

    start(p, ["postgres", "minio", "spark-master", "sftp", "iceberg-rest", "trino"], configure=configure)

    path = "/home/sftp_user/upload/pos_settlement_20261218.csv"
    with tempfile.TemporaryDirectory() as tmp:
        local = str(Path(tmp) / "day.csv")
        docker("cp", "bankstress-sftp:" + path, local)
        require(Path(local).stat().st_size > 0, "settlement fixture")
        docker("cp", local, p + "-sftp:" + path)
        docker("exec", p + "-sftp", "chmod", "644", path)
    ha.services(
        p,
        batched=True,
        io_batched=True,
        accounts=12084000,
        compact=compact,
        serving_tuned=serving_tuned,
        gold_tuned=gold_tuned,
        summary_cache=summary_cache,
    )


def ready(p, tuned):
    pattern = "ingest_all.jdbc_batch" if tuned else "ingest_all.ingest_%"
    count = ha.metadata(
        p,
        f"""select count(*) from serialized_dag d,
        jsonb_array_elements(d.data::jsonb->'dag'->'tasks') t where d.dag_id like 'bronze_%'
        and t->'__var'->>'task_id' like '{pattern}'""",
    )
    ops = ha.metadata(
        p, """select data::text like '%local[4]%' from serialized_dag where dag_id='ops_serving_sync_dag'"""
    )
    return int(count) == (3 if tuned else 23) and ops == ("t" if tuned else "f") and etl.ready(p, True)


def historical(p, day, expected):
    for layer in ("bronze", "silver", "gold", "serving"):
        spark(p + "-spark-worker-1", "scripts/benchmark/replay_contracts.py", "--cob_dt", day, "--layer", layer)
    return verify_results(p, day, stress.FIRST, expected)


def jdbc_members(p):
    code = """
import glob, json
jobs = []
for path in glob.glob('/opt/airflow/logs/dag_id=bronze_*/run_id=ha_base/task_id=ingest_all.jdbc_batch/attempt=1.log'):
    with open(path) as lines:
        for line in lines:
            if 'JDBC_JOB {' in line:
                job = json.JSONDecoder().raw_decode(line.split('JDBC_JOB ',1)[1])[0]
                job['attempt'] = path.split('/logs/', 1)[1]
                jobs.append(job)
print(json.dumps(jobs))
"""
    jobs = json.loads(docker("exec", p + "-worker1", "python", "-c", code))
    require(len(jobs) == len({j["target"] for j in jobs}) == 23, "23 JDBC tables")
    require(etl.application_count(jobs) == 3, "three JDBC drivers")
    return jobs


def reconciliation_times(p, day):
    """Keep the Airflow business-day run separate from the post-run history audit."""
    timings = {}
    for label, path in (
        ("dag", "/var/run/iceberg/reconciliation.json"),
        ("history", "/tmp/dr-reconciliation.json"),
    ):
        report = json.loads(docker("exec", p + "-spark-worker-1", "cat", path))
        rows = report["checks"]
        seconds = {f"{r['stage']}.{r['name']}": r["seconds"] for r in rows}
        require(
            report["day"] == day
            and report["failed"] == 0
            and len(rows) == len(seconds) == 36
            and all(r["scope"] == day and not r["errors"] for r in rows),
            f"{label} reconciliation timing scope",
        )
        timings[label] = {"seconds": report["seconds"], "controls": seconds}
    return timings


def measure(p, mode):
    large = mode == "stress"
    day = stress.DAY if large else ha.DAY
    result = ha.timings(p, BASE)
    rows = ha.metadata(
        p,
        """select dag_id, extract(epoch from end_date-start_date)
        from dag_run where run_id='ha_base'""",
    )
    times = {key: float(t) for key, t in (row.split("|") for row in rows.splitlines())}
    for key, group in zip(("bronze", "silver", "gold", "dbt", "serving"), ha.STAGES, strict=True):
        result[key] = max(times[name] for name in group)
    stages = ha.metadata(
        p,
        """select task_id,duration from task_instance where run_id='ha_base'
        and task_id in ('sync_serving_to_postgres','reconcile_published_data')""",
    )
    result.update({key: float(t) for key, t in (row.split("|") for row in stages.splitlines())})
    expected = 23 if mode == "base" else 3
    count = ha.metadata(
        p,
        """select count(*) from task_instance where run_id='ha_base' and
        task_id like 'ingest_all.%' and state='success' and try_number=1""",
    )
    require(int(count) == expected, "JDBC task count, no retries")
    require(
        ha.metadata(p, "select count(*) from task_instance where run_id='ha_base' and try_number>1") == "0",
        "clean measurement",
    )
    result.update(day=day, jdbc_apps=expected, members=etl.members(p))
    if mode != "base":
        result["jdbc"] = jdbc_members(p)
    if large:
        result["written"] = stress.snapshots(p, result["members"])
        result["ingested"] = bronze_proof(p, result["jdbc"])
    print("Measured", {k: v for k, v in result.items() if k not in ("jdbc", "members")}, flush=True)
    result.update(historical(p, day, stress.EXPECTED if large else 2300000))
    if large:
        result["reconciliation_times"] = reconciliation_times(p, day)
    return result


def bronze_proof(p, jobs):
    apps = {j["target"]: j["application"] for j in jobs}
    counts = {}
    for table, count in (
        ("core_txn_account", 12084000),
        ("core_card_txn", 6042000),
        ("core_online_transaction", 5035000),
    ):
        query = f"""select element_at(summary,'spark.app.id'),element_at(summary,'added-records'),
        element_at(summary,'changed-partition-count') from iceberg.bronze."{table}$snapshots"
        order by committed_at desc limit 1"""
        rows = docker("exec", p + "-trino", "trino", "--output-format", "TSV", "--execute", query)
        require(rows.split("\t") == [apps[table], str(count), "435"], "Bronze snapshot " + table)
        counts[table] = count
    return counts


def resources(p):
    raw = docker("exec", p + "-spark-worker-1", "cat", "/sys/fs/cgroup/memory.peak", "/sys/fs/cgroup/cpu.stat")
    peak, *lines = raw.splitlines()
    return dict(peak_bytes=int(peak), cpu_seconds=int(dict(line.split() for line in lines)["usage_usec"]) / 1e6)


def recovery_seconds(line, retry):
    attempts, end = retry.split("|")
    if attempts != "2" or not line.startswith("[") or "IO_FAULT after " not in line:
        raise ValueError("Missing fault or successful retry")
    stamp = line[1 : line.index("]")]
    elapsed = float(end) - datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%S.%f%z").timestamp()
    if elapsed <= 0:
        raise ValueError("Retry ended before injection")
    return round(elapsed, 3)


def fault(p, resume=False):
    ha.target(p, "worker1")
    require(ready(p, True) and ha.timings(p, BASE)["dags"] == 8, "completed tuned lab")
    require(
        not ha.metadata(p, "select dag_id from dag_run where state in ('running','queued')"),
        "idle lab",
    )
    result = {}
    for dag, task, marker in (
        (ha.BRONZE[0], "ingest_all.jdbc_batch", "jdbc_batch"),
        (ha.STAGES[-1][0], "sync_serving_to_postgres", "sync_postgres"),
    ):
        key = "/dispatch/fail-" + marker
        if not resume or not ha.metadata(p, f"select 1 from dag_run where dag_id='{dag}' and run_id='ha_fault'"):
            docker("exec", p + "-spark-worker-1", "touch", key)
            try:
                ha.trigger(p, [dag], FAULT, full_sync=marker == "sync_postgres")
                ha.stage(p, [dag], FAULT)
            finally:
                docker("exec", p + "-spark-worker-1", "rm", "-f", key)
        path = f"/opt/airflow/logs/dag_id={dag}/run_id={FAULT}/task_id={task}"
        line = docker("exec", p + "-worker1", "grep", "-m1", "IO_FAULT after", path + "/attempt=1.log")
        retry = ha.metadata(
            p,
            f"""select t.try_number,extract(epoch from t.end_date)
            from task_instance t join dag_run d using(dag_id,run_id)
            where t.dag_id='{dag}' and task_id='{task}' and t.run_id='ha_fault'
            and t.state='success' and d.state='success'""",
        )
        result[marker] = recovery_seconds(line, retry)
        print("Recovered", marker, result[marker], flush=True)
    result.update(historical(p, ha.DAY, 2300000))
    return result


def run_stages(p, mode):
    large = mode == "stress"
    ha.target(p, "worker1")
    ha.until(lambda: ready(p, mode != "base"), "serialized IO tasks")
    day = stress.DAY if large else ha.DAY
    require(
        sql(
            p,
            "banking_db",
            "select (select count(*) from core_banking.txn_account),"
            "(select count(*) from card_crm.card_txn),(select count(*) from digital_banking.online_transaction)",
        )
        == ("12084000|6042000|5035000" if large else "1200000|600000|500000"),
        "source counts",
    )
    for group in ha.STAGES:
        existing = ha.metadata(p, "select dag_id from dag_run where run_id='ha_base'").splitlines()
        missing = [d for d in group if d not in existing]
        if missing:
            ha.trigger(p, missing, BASE, day=day, backfill=stress.FIRST if large else None)
        ha.stage(p, group, BASE)


def benchmark(p, mode, resume):
    if not resume:
        if mode == "stress":
            setup_stress(p)
        else:
            ha.setup(p, batched=True, io_batched=mode == "tuned")
    run_stages(p, mode)
    capture = ha.METRICS / f"{p}-io-usage.json"
    if resume and capture.is_file():
        usage = json.loads(capture.read_text(encoding="utf-8"))
        perf = {key: usage[key] for key in ("peak_bytes", "cpu_seconds")}
    else:
        perf = resources(p)
        ha.atomic(capture, perf)
    result = measure(p, mode)
    result.update(perf)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=ha.project)
    parser.add_argument("mode", choices=("base", "tuned", "clone", "stress", "fault"))
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    p, mode = args.project, args.mode
    if mode == "clone":
        clone(p)
        return
    start_time = time.time()
    try:
        result = fault(p, args.resume) if mode == "fault" else benchmark(p, mode, args.resume)
    except Exception:
        record("io" + mode, p, start_time, False)
        raise
    record("io" + mode, p, start_time, True, **result)
    print("Verified", mode, {k: v for k, v in result.items() if k not in ("jdbc", "members")})


if __name__ == "__main__":
    main()
