"""Compare full Gold rows and physical layout across two isolated Airflow backfills."""

import argparse
import json
import re

from scripts import airflow_ha as ha
from scripts.benchmark.etl_stress import DAY
from scripts.dr_validate import require

TABLES = ("aml_monitoring", "fraud_risk_txn", "churn_prediction")
SUMMARIES = ("mart_branch_monthly_summary", "customer_transaction_summary")


def query(project, sql):
    raw = ha.docker("exec", project + "-trino", "trino", "--output-format", "TSV", "--execute", sql)
    return [line.split("\t") for line in raw.splitlines()]


def measure(project, day, table):
    source = "iceberg.gold." + table
    schema = [row[:2] for row in query(project, "SHOW COLUMNS FROM " + source)]
    require(bool(schema) and all(re.fullmatch("[a-z_][a-z_0-9]*", row[0]) for row in schema), "Gold schema")
    fields = ", ".join(f'"{name}"' for name, _ in schema)
    rows, checksum, files = query(
        project,
        f"""SELECT count(*), to_hex(checksum(ROW({fields}))), count(DISTINCT "$path")
        FROM {source} WHERE cob_dt=DATE '{day}'""",
    )[0]
    require(int(rows) > 0 and int(files) > 0 and bool(checksum), "nonempty " + table)
    return dict(schema=schema, rows=int(rows), checksum=checksum, files=int(files))


def compare(before, after, tables=TABLES):
    require(before["day"] == after["day"], "same Gold date")
    for table in tables:
        for key in ("schema", "rows", "checksum"):
            require(before[table][key] == after[table][key], f"{table} {key}")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("project", type=ha.project)
    cli.add_argument("--compare", type=ha.project)
    cli.add_argument(
        "--summaries", action="store_true", help="Include monthly branch and customer transaction summaries"
    )
    args = cli.parse_args()
    tables = TABLES + SUMMARIES if args.summaries else TABLES
    p = args.project
    ha.target(p, "worker1")
    require(
        ha.metadata(
            p, "select count(*) from dag_run where dag_id='gold_all_dag' and run_id='ha_base' and state='success'"
        )
        == "1",
        "successful Gold DAG",
    )
    day = DAY
    report = {"day": day}
    for name in tables:
        item = measure(p, day, name)
        print(name, item["rows"], item["checksum"], item["files"], flush=True)
        report[name] = item
    if args.compare:
        require(args.compare != p, "different projects")
        before = json.loads((ha.METRICS / (args.compare + "-gold-layout.json")).read_text(encoding="utf8"))
        compare(before, report, tables)
    ha.atomic(ha.METRICS / (p + "-gold-layout.json"), report)


if __name__ == "__main__":
    main()
