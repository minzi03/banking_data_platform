"""Compare identical Airflow restores using Spark worker cgroup v2 measurements."""

import argparse
import json
import time
from pathlib import Path

CG = Path("/sys/fs/cgroup")
SAMPLES = Path("/tmp/bank-memory.jsonl")
STOP = Path("/tmp/bank-memory-stop")


def counters(name):
    return {key: int(value) for key, value in (line.split() for line in (CG / name).read_text().splitlines())}


def sample():
    stats = counters("memory.stat")
    current = int((CG / "memory.current").read_text())
    return dict(
        at=time.time(),
        anon=stats["anon"],
        current=current,
        working=max(0, current - stats["inactive_file"]),
        swap=int((CG / "memory.swap.current").read_text()),
        cpu=counters("cpu.stat")["usage_usec"],
    )


def collect():
    deadline = time.monotonic() + 14400
    with SAMPLES.open("x") as stream:
        while time.monotonic() < deadline:
            print(json.dumps(sample()), file=stream, flush=True)
            if STOP.exists():
                break
            time.sleep(1)


def summarize(rows, windows):
    result = {}
    for name, (begin, end) in windows.items():
        points = [r for r in rows if begin <= r["at"] <= end]
        if len(points) < 2 or max(b["at"] - a["at"] for a, b in zip(points, points[1:], strict=False)) > 10:
            raise ValueError("Insufficient samples for " + name)
        if points[0]["at"] - begin > 10 or end - points[-1]["at"] > 10:
            raise ValueError("Incomplete sampling for " + name)
        result[name] = {key: max(r[key] for r in points) for key in ("anon", "current", "working", "swap")}
        result[name]["samples"] = len(points)
        result[name]["cpu"] = round((points[-1]["cpu"] - points[0]["cpu"]) / 1e6, 3)
    return result


def windows_for(p):
    from scripts import airflow_ha as ha

    rows = ha.metadata(
        p,
        """select dag_id,extract(epoch from start_date),extract(epoch from end_date)
        from dag_run where run_id='ha_base' and state='success'""",
    )
    times = {name: (float(lo), float(hi)) for name, lo, hi in (line.split("|") for line in rows.splitlines())}
    windows = {}
    for name, group in zip(("bronze", "silver", "gold", "dbt", "serving"), ha.STAGES, strict=True):
        windows[name] = min(times[d][0] for d in group), max(times[d][1] for d in group)
    windows["e2e"] = windows["bronze"][0], windows["serving"][1]
    return windows


def trial(p, large, compact, serving_tuned=False, gold_tuned=False, summary_cache=False):
    from scripts import airflow_ha as ha
    from scripts.benchmark import io_performance as io
    from scripts.dr_validate import require

    worker = p + "-spark-worker-1"
    mode = "stress" if large else "tuned"
    ha.target(p, "worker1")
    require(
        not ha.metadata(p, "select dag_id from dag_run where run_id='ha_base' or state in ('running','queued')"),
        "fresh idle lab",
    )
    require(
        ha.docker("exec", worker, "cat", "/sys/fs/cgroup/memory.max") == str((6144 if compact else 9000) * 1024**2),
        "expected worker limit",
    )
    if compact:
        ha.until(
            lambda: (
                ha.metadata(
                    p,
                    """select count(*) from serialized_dag d,
            jsonb_array_elements(d.data::jsonb->'dag'->'tasks') t
            where t->'__var'->>'pool'='bank_spark_batch'
            and t->'__var'->>'bash_command' like '%--master %local[%'""",
                )
                == "13"
            ),
            "compact Spark tasks",
        )
        count = ha.metadata(
            p,
            """select count(*) from serialized_dag d,
            jsonb_array_elements(d.data::jsonb->'dag'->'tasks') t
            where d.dag_id='ops_serving_sync_dag'
            and t->'__var'->>'pool'='bank_spark_batch'
            and t->'__var'->>'bash_command' like '%spark.banking.mirrorPartitions=96%'""",
        )
        require(count == ("2" if serving_tuned else "0"), "Serving profile")
        clustered, summaries = ha.metadata(
            p,
            """select
                count(*) filter (where t->'__var'->>'bash_command' like '%spark.banking.goldClusteredWrite=true%'),
                count(*) filter (where t->'__var'->>'bash_command' like '%spark.banking.goldSummaryCache=true%')
            from serialized_dag d, jsonb_array_elements(d.data::jsonb->'dag'->'tasks') t
            where d.dag_id='gold_all_dag' and t->'__var'->>'pool'='bank_spark_batch'""",
        ).split("|")
        require(clustered == ("3" if gold_tuned else "0"), "Gold profile")
        require(summaries == ("3" if summary_cache else "0"), "Gold summary profile")
    ha.docker("exec", "-d", worker, "python3", "/opt/project/scripts/benchmark/spark_memory.py", "sample")
    try:
        io.run_stages(p, mode)
        perf = io.resources(p)
    finally:
        ha.docker("exec", worker, "touch", STOP.as_posix())
    time.sleep(2)
    rows = [json.loads(line) for line in ha.docker("exec", worker, "cat", SAMPLES.as_posix()).splitlines()]
    by_stage = summarize(rows, windows_for(p))
    ha.atomic(ha.METRICS / f"{p}-usage.json", by_stage)
    events = dict(
        line.split() for line in ha.docker("exec", worker, "cat", "/sys/fs/cgroup/memory.events").splitlines()
    )
    require(events["oom"] == events["oom_kill"] == "0", "no worker OOM")
    perf.update(
        stages=by_stage,
        limit_bytes=(6144 if compact else 9000) * 1024**2,
        oom=int(events["oom_kill"]),
        pressure=int(events["max"]),
        **by_stage["e2e"],
    )
    peak, weight, pooled = ha.metadata(
        p,
        """with tasks as (
        select start_date,end_date,pool_slots,pool from task_instance
        where run_id='ha_base' and state='success' and
        (task_id like 'ingest_all.%' or task_id like '%.batch_%' or task_id in
        ('ingest_pos_settlement','sync_serving_to_postgres','reconcile_published_data'))),
        spans as (select t.start_date,count(*) as n,sum(a.pool_slots) as slots
        from (select distinct start_date from tasks) t join tasks a
        on t.start_date>=a.start_date and t.start_date<a.end_date group by t.start_date)
        select max(n),max(slots),(select count(*) from tasks where pool='bank_spark_batch') from spans""",
    ).split("|")
    if compact:
        require(int(weight) <= 2 and pooled == "13" and by_stage["e2e"]["swap"] == 0, "pool and swap limits")
    perf.update(parallel=int(peak), slots=int(weight))
    print("Usage", perf, flush=True)
    result = io.measure(p, mode)
    result.update(perf)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["sample", "baseline", "compact", "serving", "gold", "summaries"])
    parser.add_argument("project", nargs="?")
    parser.add_argument("--large", action="store_true")
    parser.add_argument(
        "--small-risk-groups", action="store_true", help="Test 16 MiB Parquet groups on a fresh Gold stress clone"
    )
    parser.add_argument("--prepared", action="store_true", help="Use a freshly prepared, idle HA lab")
    args = parser.parse_args()
    if args.small_risk_groups and (args.action != "gold" or not args.large or args.prepared):
        parser.error("--small-risk-groups requires gold --large on a fresh clone")
    if args.action == "sample":
        collect()
        return
    from scripts import airflow_ha as ha
    from scripts.benchmark import io_performance as io

    if not args.project:
        parser.error("Specify an isolated restore project")
    p = ha.project(args.project)
    summary_cache = args.action == "summaries"
    gold_tuned = summary_cache or args.action == "gold"
    serving_tuned = gold_tuned or args.action == "serving"
    if serving_tuned and not args.large:
        parser.error("Use serving, gold or summaries with --large for the historical backfill")
    compact = serving_tuned or args.action == "compact"
    action = "mem" + args.action + ("large" if args.large else "daily")
    if args.small_risk_groups:
        action += "16m"
    start = time.time()
    try:
        if not args.prepared:
            if args.large:
                io.setup_stress(
                    p, compact=compact, serving_tuned=serving_tuned, gold_tuned=gold_tuned, summary_cache=summary_cache
                )
            else:
                ha.setup(p, batched=True, io_batched=True, compact=compact)
        if args.small_risk_groups:
            from scripts.benchmark import risk_backfill

            risk_backfill.run(p, "prepare")
        result = trial(p, args.large, compact, serving_tuned, gold_tuned, summary_cache)
        if args.small_risk_groups:
            risk_backfill.run(p, "small")
    except Exception:
        ha.record(action, p, start, False)
        raise
    ha.record(action, p, start, True, **result)
    print("Verified", action, result["seconds"], result["peak_bytes"])


if __name__ == "__main__":
    main()
