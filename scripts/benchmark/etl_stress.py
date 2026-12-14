"""Phase 7.1: full Silver backfill and Gold replay on a copy of the seven-day fixture."""

import argparse
import ast
import json
import runpy
import subprocess
import time

from scripts import airflow_ha as ha
from scripts.disaster_recovery import ROOT, docker, record
from scripts.dr_stack import start
from scripts.dr_validate import require, spark, sql, verify_results

FIRST = "2025-10-10"
DAY = "2026-12-18"
EXPECTED = 23161000


def batches(layer):
    filename = {"silver": "silver_all_dag.py", "gold": "gold_mart360_dag.py"}[layer]
    tree = ast.parse((ROOT / "airflow/dags" / layer / filename).read_text(encoding="utf-8"))
    groups = runpy.run_path(str(ROOT / "airflow/plugins/spark_batches.py"))["groups"]
    names = ("DIM_JOBS", "FACT_JOBS") if layer == "silver" else ("PHASE1_JOBS", "PHASE2_JOBS")
    plans = {
        n.targets[0].id: ast.literal_eval(n.value)
        for n in tree.body
        if isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name) and n.targets[0].id in names
    }
    for name in names:
        for group in groups(plans[name]):
            yield [("gold_job" if layer == "gold" else row[1].removesuffix(".py")) + ":" + row[-1] for row in group]


def guard(p):
    ha.project(p)
    for name in ("postgres-data", "minio-data"):
        label = docker("volume", "inspect", "-f", '{{index .Labels "bank.etl7"}}', p + "_" + name)
        require(label == "stress", "dedicated stress copy " + name)


def setup(p):
    guard(p)
    require(not ha.inventory(p), "fresh stress project")

    def configure(cfg):
        cfg["services"]["spark-worker-1"]["environment"]["BANK_FIXTURE_PROJECT"] = p
        cfg["services"]["postgres"]["mem_limit"] = 1600 * 1024**2

    start(p, ["postgres", "minio", "spark-master", "iceberg-rest", "trino", "spark-worker-1"], configure=configure)


def replay(p, layer):
    start_time = time.monotonic()
    jobs = []
    for group in batches(layer):
        args = ["--layer", layer, "--jobs", *group, "--cob_dt", DAY]
        if layer == "silver":
            args.extend(["--backfill_from", FIRST])
        print("Replay", layer, group, flush=True)
        out = subprocess.check_output(
            [
                "docker",
                "exec",
                "-w",
                "/opt/project",
                p + "-spark-worker-1",
                "/opt/spark/bin/spark-submit",
                "--master",
                "local[6]",
                "--driver-memory",
                "5g",
                "--conf",
                "spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=8",
                "--conf",
                "spark.sql.defaultCatalog=spark_catalog",
                "--conf",
                "spark.sql.shuffle.partitions=96",
                "code_etl/shared/spark/batch_jobs.py",
                *args,
            ],
            text=True,
            encoding="utf-8",
            timeout=2400,
        )
        entries = [
            json.loads(line.removeprefix("BATCH_JOB ")) for line in out.splitlines() if line.startswith("BATCH_JOB ")
        ]
        require(len(entries) == len(group), "all group members finished")
        print(entries, flush=True)
        jobs.extend(entries)
    return time.monotonic() - start_time, jobs


def snapshots(p, jobs):
    """Prove the replay replaced all 435 daily partitions, not just the last one."""
    apps = {j["target"]: j["application"] for j in jobs}
    expected = {"fact_txn_account": 12084000, "fact_card_txn": 6042000, "fact_online_transaction": 5035000}
    query = " UNION ALL ".join(
        f"""(SELECT '{table}', element_at(summary, 'spark.app.id'), element_at(summary, 'added-records'),
        element_at(summary, 'changed-partition-count') FROM iceberg.silver."{table}$snapshots"
        ORDER BY committed_at DESC LIMIT 1)"""
        for table in expected
    )
    rows = docker("exec", p + "-trino", "trino", "--output-format", "TSV", "--execute", query)
    observed = {}
    for row in rows.splitlines():
        table, app, records, partitions = row.split("\t")
        require(apps[table] == app and partitions == "435", "replay application and partitions " + table)
        observed[table] = int(records)
    require(observed == expected, "all transactions rewritten")
    return observed


def verify(p):
    query = " UNION ALL ".join(
        f"SELECT '{table}', count_if(cob_dt <= DATE '2026-12-11'), count(*) FROM iceberg.silver.{table}"
        for table in ("fact_txn_account", "fact_card_txn", "fact_online_transaction")
    )
    rows = docker("exec", p + "-trino", "trino", "--output-format", "TSV", "--execute", query)
    print(rows, flush=True)
    require(len(rows.splitlines()) == 3, "fact inventory")
    for i, expected in [(1, 23000000), (2, EXPECTED)]:
        require(sum(int(row.split("\t")[i]) for row in rows.splitlines()) == expected, f"Silver scope {expected}")
    for layer in ("bronze", "silver", "gold", "serving"):
        spark(p + "-spark-worker-1", "scripts/benchmark/fixture_contracts.py", "--cob_dt", DAY, "--layer", layer)
    return verify_results(p, DAY, FIRST, EXPECTED)


def run(p):
    guard(p)
    counts = sql(
        p,
        "banking_db",
        """select (select count(*) from core_banking.txn_account),
            (select count(*) from card_crm.card_txn),(select count(*) from digital_banking.online_transaction);""",
    )
    require(counts == "12084000|6042000|5035000", "stress source counts " + counts)
    silver, dims_facts = replay(p, "silver")
    gold, marts = replay(p, "gold")
    jobs = dims_facts + marts
    require(len({j["target"] for j in jobs}) == 37, "37 distinct Silver and Gold jobs")
    require(len({j["application"] for j in jobs}) == 7, "seven Spark applications")
    result = dict(day=DAY, seconds=silver + gold, silver=silver, gold=gold, applications=7, jobs=37, members=jobs)
    print(json.dumps(result), flush=True)
    result["written"] = snapshots(p, jobs)
    result.update(verify(p))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=ha.project)
    parser.add_argument("--resume", action="store_true", help="Replay all batches on an already started copy")
    args = parser.parse_args()
    started = time.time()
    try:
        if not args.resume:
            setup(args.project)
        data = run(args.project)
    except Exception:
        record("etlstress", args.project, started, False)
        raise
    record("etlstress", args.project, started, True, **data)
