"""Apply/verify local Phase 5.1 policies. Run from the repository with python -m scripts.governed_reporting."""

import argparse
import json
import re
import subprocess
import time
from statistics import median
from uuid import uuid4

from governance.rbac import BRANCHES, CLASSIFICATION, CUSTOMERS, FRAUD, REPORTING
from scripts.disaster_recovery import ROOT, record
from scripts.dr_validate import spark
from scripts.verify_trino_access_control import Trino, load_passwords


def check(condition, label):
    if not condition:
        raise ValueError(label)


TLS_ENV = 'export PGHOST=postgres PGPASSWORD="$POSTGRES_PASSWORD" PGSSLMODE=verify-full PGSSLROOTCERT="$PGDATA/banking-tls/server.crt"; '


def pg(query, database="banking_db", denied=False, *, tls=None):
    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            "banking-postgres",
            "sh",
            "-ec",
            (
                TLS_ENV
                if tls
                else ('if test -f "$PGDATA/banking-tls/server.crt"; then ' + TLS_ENV + "fi; " if tls is None else "")
            )
            + 'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1"',
            "report",
            database,
        ],
        input=query,
        text=True,
        encoding="utf-8",
        capture_output=True,
        check=False,
    )
    if denied:
        check(result.returncode != 0 and "permission denied" in result.stderr, "Expected PostgreSQL denial")
    elif result.returncode:
        raise RuntimeError(result.stderr[-600:])
    return result.stdout.strip()


def trino(query, user="trino", *args, denied=False):
    result = Trino("banking-trino", load_passwords()).run(user, query, *args)
    if denied:
        check(result.returncode != 0 and "Access Denied" in result.stderr, "Expected Trino denial")
    elif result.returncode:
        raise RuntimeError(result.stderr[-500:])
    return result.stdout.strip()


def superset(action):
    cmd = ["docker", "exec", "-i", "banking-superset", "python", "-", action]
    result = subprocess.run(
        cmd, input=(ROOT / "docker/superset/import_dashboards.py").read_bytes(), capture_output=True, check=False
    )
    if result.returncode:
        raise RuntimeError(result.stderr.decode()[-600:])
    return {
        name: json.loads(counts) for name, counts in re.findall(r"^SCOPE (\w+) (.+)$", result.stdout.decode(), re.M)
    }


def inventory():
    for table, tiers in CLASSIFICATION.items():
        cols = [col for names in tiers.values() for col in names.split()]
        check(len(cols) == len(set(cols)), "Duplicate classification")
        actual = {row.split(",")[0] for row in trino(f"DESCRIBE iceberg.serving.{table}").splitlines()}
        replica = set(
            pg(
                f"SELECT column_name FROM information_schema.columns WHERE table_schema='serving' AND table_name='{table}'"
            ).splitlines()
        )
        check(
            actual == replica == set(cols),
            f"Review unclassified fields: {table} {actual ^ set(cols)} {replica ^ set(cols)}",
        )
    check(
        pg(
            "select (select count(*) from core_banking.txn_account),(select count(*) from card_crm.card_txn),(select count(*) from digital_banking.online_transaction)"
        )
        == "1200000|600000|500000",
        "Source counts",
    )
    check(
        trino(
            "select (select count(*) from iceberg.silver.fact_txn_account),(select count(*) from iceberg.silver.fact_card_txn),(select count(*) from iceberg.silver.fact_online_transaction)"
        )
        == "1200000,600000,500000",
        "Silver counts",
    )


def audit():
    # Only opaque identifiers, action and status. Never copy statement text, parameters or dashboard payloads.
    names = ",".join(f"'{role}'" for role in (*REPORTING, "superset"))
    rows = trino(f"""SELECT query_id, "user", state FROM system.runtime.queries
        WHERE "user" IN ({names}) AND state IN ('FINISHED','FAILED')""")
    events = []
    for row in rows.splitlines():
        key, user, state = row.split(",")
        events.append(["trino", user, user, "query", state, key])
    logs = pg(
        """select l.id,l.user_id,l.action from logs l
        where l.user_id is not null and l.action in ('ChartDataRestApi.data','DashboardRestApi.get','log')
        order by l.id desc limit 1000""",
        "superset",
    )
    for row in logs.splitlines():
        key, user, action = row.split("|")
        events.append(["superset", user, "user", action, "logged", key])
    payload = json.dumps(events).encode().hex()
    pg(f"""INSERT INTO governed.access_event(engine,actor,principal,resource,outcome,external_id)
        SELECT e->>0,e->>1,e->>2,e->>3,e->>4,e->>5
        FROM jsonb_array_elements(convert_from(decode('{payload}','hex'),'UTF8')::jsonb) e
        ON CONFLICT (engine,external_id) DO NOTHING""")
    return int(pg("SET ROLE governance_auditor; SELECT count(*) FROM governed.access_event"))


def pg_sample(query, role=None):
    result = pg((f"SET ROLE {role};" if role else "") + "\n\\timing on\n" + (query + ";\n") * 6)
    times = re.findall(r"^Time: ([\d.]+) ms", result, re.M)
    rows = [line.replace("|", ",") for line in result.splitlines() if "|" in line]
    check(len(times) == 6, "psql timings")
    return rows, median(map(float, times[1:]))


def trino_sample(query, role="trino"):
    tag = "scope" + uuid4().hex[:12]
    rows = trino((query + ";") * 6, role, "--source", tag).splitlines()
    durations = trino(f"""SELECT date_diff('millisecond',created,"end") FROM system.runtime.queries
        WHERE source='{tag}' AND state='FINISHED' ORDER BY created""").splitlines()
    check(len(durations) == 6, "Trino timings")
    return rows, median(map(int, durations[1:]))


def measure():
    # The same aggregates and predicates. Exclude warm-up but verify all six results.
    stats = {}
    sources = """SELECT 'account',count(*),sum(txn_amount) FROM core_banking.txn_account
        UNION ALL SELECT 'card',count(*),sum(txn_amount) FROM card_crm.card_txn
        UNION ALL SELECT 'online',count(*),sum(amount) FROM digital_banking.online_transaction ORDER BY 1"""
    silver = re.sub(r"(core_banking|card_crm|digital_banking)\.", "iceberg.silver.fact_", sources)
    raw, stats["source"] = pg_sample(sources)
    scoped, stats["auditor"] = pg_sample("SELECT * FROM governed.source_totals() ORDER BY 1", "governance_auditor")
    facts, stats["silver"] = trino_sample(silver)
    check(len(raw) == 18 and raw == raw[:3] * 6 == scoped == facts, "Transaction counts and amounts")
    select = "SELECT count(*),sum(txn_amount) FROM "
    suffix = f"serving.{FRAUD}"
    raw, stats["pg_base"] = pg_sample(select + suffix + " WHERE risk_level>=2")
    scoped, stats["pg_policy"] = pg_sample(select + "governed.risk_metrics()", "risk_review")
    base, stats["trino_base"] = trino_sample(select + "iceberg." + suffix + " WHERE risk_level>=2")
    policy, stats["trino_policy"] = trino_sample(select + "iceberg." + suffix, "risk_review")
    check(len(raw) == 6 and raw == raw[:1] * 6 == scoped == base == policy, "Risk totals")
    return stats


def verify():
    inventory()
    print("Inventory verified", flush=True)
    scopes = superset("--check-roles")
    check(set(scopes) == set(REPORTING), "BI coverage")
    for code in BRANCHES:
        role = "branch_" + code.lower()
        ref = int(pg(f"SELECT count(*) FROM serving.{CUSTOMERS} WHERE primary_branch_code='{code}'"))
        check(ref > 0 and scopes[role] == {code: ref}, "BI branch")
        query = "SELECT primary_branch_code,count(*) FROM "
        check(
            pg(f"SET ROLE {role};" + query + "governed.customer_metrics() GROUP BY 1") == f"{code}|{ref}", "PG branch"
        )
        check(trino(query + f"iceberg.serving.{CUSTOMERS} GROUP BY 1", role) == f"{code},{ref}", "Trino branch")
    high = pg(f"SELECT risk_level,count(*) FROM serving.{FRAUD} WHERE risk_level>=2 GROUP BY 1")
    check(
        {k.split()[0]: str(v) for k, v in scopes["risk_review"].items()}
        == dict(row.split("|") for row in high.splitlines()),
        "BI risk",
    )
    for role in REPORTING:
        risk = role == "risk_review"
        other = CUSTOMERS if risk else FRAUD
        table = FRAUD if risk else CUSTOMERS
        pg(f"SET ROLE {role}; SELECT count(*) FROM serving.{table}", denied=True)
        pg(
            f"SET ROLE {role}; SELECT * FROM governed." + ("customer_metrics()" if risk else "risk_metrics()"),
            denied=True,
        )
        trino(f"SELECT count(*) FROM iceberg.serving.{other}", role, denied=True)
        trino(f"SELECT count(customer_id) FROM iceberg.serving.{table}", role, denied=True)
    pg("SET ROLE governance_auditor; SELECT * FROM governed.customer_metrics()", denied=True)
    check(
        pg("SET ROLE branch_br030;SELECT count(*) FROM governed.access_event WHERE principal<>current_user") == "0",
        "Audit RLS",
    )
    print("Scopes and denials verified", scopes, flush=True)
    stats = measure()
    stats.update(events=audit(), transactions=2300000, roles=len(scopes), denials=4 * len(scopes) + 1)
    check(
        pg("""select count(distinct dataset_id),count(*),count(*) filter(where check_status is distinct from 'PASS')
        from opslakehouse.contract_validation_log where cob_dt='2026-12-13'""")
        == "34|173|0",
        "Original contracts",
    )
    stats.update(contracts=34, checks=173)
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("apply", "audit", "verify", "run"))
    action = parser.parse_args().action
    if action == "apply":
        inventory()
        pg((ROOT / "docker/init_postgres/25_governed_reporting.sql").read_text(encoding="utf-8"))
        superset("--apply-roles")
        return
    if action == "audit":
        print("Audit events", audit())
        return
    start = time.time()
    try:
        if action == "run":
            for layer in ("bronze", "silver", "gold", "serving"):
                spark(
                    "banking-spark-worker-1",
                    "code_etl/shared/ops/contract_validation.py",
                    "--cob_dt",
                    "2026-12-13",
                    "--layer",
                    layer,
                )
        stats = verify()
        record("governance", "docker", start, True, **stats)
        print(stats)
    except Exception:
        record("governance", "docker", start, False)
        raise


if __name__ == "__main__":
    main()
