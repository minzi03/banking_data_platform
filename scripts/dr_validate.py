"""Validate a restored drill. Uses the original Spark jobs and contract registry."""

import argparse
import json
import subprocess
import time
from datetime import date

if __package__:
    from .disaster_recovery import METRICS, docker, record
    from .dr_stack import project_name
else:
    from disaster_recovery import METRICS, docker, record
    from dr_stack import project_name


def sql(project, db, query):
    return subprocess.check_output(
        [
            "docker",
            "exec",
            "-i",
            project + "-postgres",
            "sh",
            "-ec",
            'exec psql -X -v ON_ERROR_STOP=1 -At -U "${POSTGRES_USER:-banking_admin}" -d "$1"',
            "dr",
            db,
        ],
        input=query,
        text=True,
    ).strip()


def require(test, label):
    if not test:
        raise ValueError("Recovery check failed: " + label)
    print("OK", label, flush=True)


def spark(worker, job, *args):
    command = [
        "docker",
        "exec",
        "-w",
        "/opt/project",
        worker,
        "sh",
        "-ec",
        'export DB_PASSWORD="$POSTGRES_PASSWORD"; exec /opt/spark/bin/spark-submit "$@"',
        "dr",
        "--master",
        "local[3]",
        "--driver-memory",
        "2500m",
        "--conf",
        "spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=4",
        "--conf",
        "spark.sql.shuffle.partitions=96",
        "--conf",
        "spark.sql.adaptive.coalescePartitions.enabled=true",
        "--conf",
        "spark.sql.defaultCatalog=spark_catalog",
        job,
        *args,
    ]
    print("Running", job, *args, flush=True)
    subprocess.run(command, check=True, timeout=1800)


def validate(project, day, first, expected):
    project_name(project)
    worker = project + "-spark-worker-1"
    require(
        docker(
            "exec",
            project + "-sftp",
            "test",
            "-s",
            "/home/sftp_user/upload/pos_settlement_" + day.replace("-", "") + ".csv",
        )
        == "",
        "SFTP settlement",
    )
    trino_probe = """
from superset.app import create_app
with create_app().app_context():
    from superset.extensions import db
    from superset.models.core import Database
    conn=db.session.query(Database).filter_by(database_name='Trino (Lakehouse)').one()
    rows=conn.get_df('SELECT count(*) FROM iceberg.serving.mart_customer_360_current')
    print(int(rows.iloc[0,0]))
"""
    count = int(docker("exec", project + "-superset", "python", "-c", trino_probe).splitlines()[-1])
    require(count > 0, "Superset to Trino / Customer 360: " + str(count))
    numbers = sql(
        project,
        "banking_db",
        """select (select count(*) from core_banking.txn_account),
          (select count(*) from card_crm.card_txn),(select count(*) from digital_banking.online_transaction);""",
    )
    require(sum(map(int, numbers.split("|"))) == expected, "source counts " + numbers)
    require(
        sql(
            project,
            "banking_db",
            f"""select count(*) from serving._sync_state
        where cob_dt='{day}' and relation_id=to_regclass(target_name);""",
        )
        == "21",
        "21 serving relations",
    )
    require(sql(project, "iceberg_catalog", "select count(*)>0 from iceberg_tables;") == "t", "Iceberg catalog")
    require(
        sql(
            project,
            "airflow",
            "select (select count(*) from dag where is_active)>0 and not exists (select 1 from import_error);",
        )
        == "t",
        "Airflow metadata",
    )
    require(
        sql(
            project,
            "superset",
            """select count(distinct d.id),count(distinct ds.slice_id)
        from dashboards d join dashboard_slices ds on ds.dashboard_id=d.id
        where d.published and d.slug in ('executive-summary','customer-360','loan-portfolio',
        'transaction-analytics','fraud-monitoring','merchant-payments');""",
        )
        == "6|48",
        "Superset 6 dashboards / 48 charts",
    )
    require(
        sql(project, "banking_db", "select count(*) from pg_replication_slots where active and wal_status!='lost';")
        == "3",
        "3 active slots",
    )
    connectors = json.loads(
        docker(
            "exec",
            worker,
            "python3",
            "-c",
            "import urllib.request;print(urllib.request.urlopen('http://debezium:8083/connectors?expand=status',timeout=10).read().decode())",
        )
    )
    require(
        len(connectors) == 3
        and all(
            item["status"]["connector"]["state"] == "RUNNING"
            and item["status"]["tasks"]
            and all(task["state"] == "RUNNING" for task in item["status"]["tasks"])
            for item in connectors.values()
        ),
        "Debezium tasks",
    )
    lag = json.loads(
        docker(
            "exec",
            "-w",
            "/opt/project",
            worker,
            "python3",
            "scripts/measure_cdc_lag.py",
            "--require-drained",
            "--timeout",
            "120",
        ).splitlines()[-1]
    )
    require(len(lag["streams"]) == 7 and all(r["lag"] == 0 for r in lag["streams"].values()), "7 drained streams")
    return validate_data(project, day, first, expected)


def validate_data(project, day, first, expected):
    """Re-run each original contract and the full reconciliation after a recovery."""
    worker = project_name(project) + "-spark-worker-1"
    for layer in ("bronze", "silver", "gold", "serving"):
        spark(worker, "code_etl/shared/ops/contract_validation.py", "--cob_dt", day, "--layer", layer)
    return verify_results(project, day, first, expected)


def verify_results(project, day, first, expected):
    """Check the original contract log and rerun full reconciliation."""
    worker = project_name(project) + "-spark-worker-1"
    totals = sql(
        project,
        "banking_db",
        f"""select count(distinct dataset_id),count(*),
        count(*) filter(where check_status is distinct from 'PASS')
        from opslakehouse.contract_validation_log where cob_dt='{day}';""",
    )
    require(totals == "34|173|0", "original contracts " + totals)
    spark(
        worker,
        "code_etl/shared/ops/e2e_reconciliation.py",
        "--cob_dt",
        day,
        "--from-date",
        first,
        "--output",
        "/tmp/dr-reconciliation.json",
    )
    report = json.loads(docker("exec", worker, "cat", "/tmp/dr-reconciliation.json"))
    require(report["failed"] == 0 and len(report["checks"]) == 36, "36 reconciliation checks")
    amounts = [c["counts"]["rows_source"] for c in report["checks"] if c["stage"] == "transactions"]
    require(len(amounts) == 3 and sum(amounts) == expected, "full reconciliation scope")
    return {"contracts": 34, "checks": 173, "reconciled": 36, "transactions": expected}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=project_name)
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    parser.add_argument("--first", required=True, type=date.fromisoformat)
    parser.add_argument("--expected", required=True, type=int)
    parser.add_argument("--incident", type=float, required=True, help="Actual simulated loss time, epoch seconds")
    args = parser.parse_args()
    restored = json.loads((METRICS / f"{args.project}-restore.json").read_text())
    if not restored["ok"] or not restored["snapshot"] <= args.incident <= restored["started"]:
        raise ValueError("Incident must be between the backup point and restore start")
    outcome = {"rpo": args.incident - restored["snapshot"]}
    try:
        outcome.update(validate(args.project, str(args.day), str(args.first), args.expected))
    except Exception:
        record("drill", args.project, args.incident, False, **outcome)
        raise
    outcome["rto"] = time.time() - args.incident
    record("drill", args.project, args.incident, True, **outcome)
    print(json.dumps(outcome))


if __name__ == "__main__":
    main()
