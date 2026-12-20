"""Paired write cost of timestamp indexes on logged shadow tables in a disposable stress lab."""

import argparse
import json
import statistics

from scripts import airflow_ha as ha
from scripts.dr_validate import require, sql

WARM = 2
PAIRS = 8
# Each SELECT uses the same stable inputs in both arms, independent of execution order.
TABLES = {
    "account": (
        "core_banking.txn_account",
        "txn_date",
        12000,
        "txn_id, account_id, customer_id, txn_date, txn_amount, txn_type, debit_credit, balance_after, channel, created_ts",
        "id, id%20000, id%10000, ts, 1000, 'DEPOSIT', 'C', 2000, 'ATM', ts",
    ),
    "card": (
        "card_crm.card_txn",
        "txn_date",
        6000,
        "txn_id, card_id, customer_id, txn_date, txn_amount, txn_type, channel, status, created_ts",
        "id, id%15000, id%10000, ts, 1000, 'PURCHASE', 'POS', 'SUCCESS', ts",
    ),
    "online": (
        "digital_banking.online_transaction",
        "transaction_date",
        5000,
        "transaction_id, account_id, customer_id, transaction_type, channel, amount, transaction_date, created_ts",
        "id, id%20000, id%10000, 'TRANSFER', 'WEB', 1000, ts, ts",
    ),
}


def statements():
    yield "BEGIN"
    yield "SET LOCAL lock_timeout='2s'"
    yield "CREATE SCHEMA bench714"
    for name, (source, event, _, _, _) in TABLES.items():
        for arm in ("base", "indexed"):
            yield f"CREATE TABLE bench714.{name}_{arm} (LIKE {source} INCLUDING ALL)"
        yield f"CREATE INDEX {name}_event ON bench714.{name}_indexed ({event})"
    yield """CREATE FUNCTION bench714.measure(query text) RETURNS json LANGUAGE plpgsql AS $$
        DECLARE report json;
        BEGIN
            EXECUTE 'EXPLAIN (ANALYZE, WAL, TIMING OFF, FORMAT JSON) ' || query INTO report;
            RETURN json_build_object('ms',report->0->'Execution Time','wal',report->0->'Plan'->'WAL Bytes');
        END $$"""
    for i in range(WARM + PAIRS):
        for arm in ("base", "indexed") if i % 2 == 0 else ("indexed", "base"):
            for name, (_, _, n, columns, values) in TABLES.items():
                yield f"""SELECT json_build_array({i},'{arm}','{name}',bench714.measure($query$
                    INSERT INTO bench714.{name}_{arm} ({columns})
                    SELECT {values} FROM (
                        SELECT {i * n}+g AS id, timestamp '2026-12-18 17:00:00' + {i} * interval '1 day'
                            + ((g*7919)%86400) * interval '1 second' AS ts
                        FROM generate_series(1,{n}) AS g
                    ) AS input
                $query$))"""
    for name, (_, _, n, _, _) in TABLES.items():
        yield f"""SELECT json_build_array('parity','{name}',
            (SELECT count(*) FROM bench714.{name}_base) = {n * (WARM + PAIRS)}
            AND (SELECT count(*) FROM bench714.{name}_indexed) = {n * (WARM + PAIRS)}
            AND NOT EXISTS (SELECT * FROM bench714.{name}_base EXCEPT ALL SELECT * FROM bench714.{name}_indexed),
            pg_relation_size('bench714.{name}_event'))"""
    yield "ROLLBACK"


def summarize(output):
    samples = {}
    sizes = {}
    for line in output.splitlines():
        if not line.startswith("["):
            continue
        i, arm, name, data = json.loads(line)
        if i == "parity":
            if name is not True or data <= 0:
                raise ValueError("Shadow table mismatch")
            sizes[arm] = data
        else:
            if data["ms"] <= 0 or data["wal"] <= 0:
                raise ValueError("Missing timing or WAL")
            samples[i, arm, name] = data
    if sizes.keys() != TABLES.keys() or len(samples) != (WARM + PAIRS) * 2 * len(TABLES):
        raise ValueError("Incomplete write trial")
    result = {"index_bytes": sizes}
    for arm in ("base", "indexed"):
        result[arm] = {}
        for field in ("ms", "wal"):
            values = [sum(samples[i, arm, name][field] for name in TABLES) for i in range(WARM, WARM + PAIRS)]
            result[arm][field] = statistics.median(values)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=ha.project)
    p = parser.parse_args().project
    ha.target(p, "worker1")
    volume = p + "_postgres-data"
    require(ha.docker("volume", "inspect", "-f", '{{index .Labels "bank.io72"}}', volume) == p, "owned postgres")
    require(ha.docker("inspect", "-f", "{{range .Mounts}}{{.Name}}{{end}}", p + "-postgres") == volume, "clone mount")
    require(ha.docker("network", "inspect", "-f", "{{.Internal}}", p + "_isolated") == "true", "internal network")
    require(
        ha.docker(
            "inspect",
            "-f",
            "{{.HostConfig.NetworkMode}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}",
            p + "-spark-worker-1",
        )
        == p + "_isolated 6442450944 6442450944",
        "6 GiB worker without swap",
    )
    require(not ha.metadata(p, "select dag_id from dag_run where state in ('queued','running')"), "idle lab")
    for source, event, *_ in TABLES.values():
        existing = sql(
            p,
            "banking_db",
            f"""SELECT count(*) FROM pg_index i
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
            WHERE i.indrelid = '{source}'::regclass AND a.attname = '{event}'""",
        )
        require(existing == "0", "baseline without leading timestamp index " + source)
    result = summarize(sql(p, "banking_db", ";\n".join(statements()) + ";"))
    ha.atomic(ha.METRICS / f"{p}-index-writes.json", result)
    print(result)


if __name__ == "__main__":
    main()
