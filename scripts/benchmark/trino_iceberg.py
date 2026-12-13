"""Measure the same Trino workload before/after maintenance, on an idle lab."""

import argparse
import hashlib
import json
import math
import re
from datetime import date
from pathlib import Path


def workload(day):
    cutoff = date.fromisoformat(day).isoformat()
    queries = {}
    for source, fact, raw, key, amount, limit in (
        ("account", "fact_txn_account", "core_transaction_cdc", "txn_id", "txn_amount", 12000000),
        ("card", "fact_card_txn", "card_transaction_cdc", "txn_id", "txn_amount", 6000000),
        ("online", "fact_online_transaction", "online_transaction_cdc", "transaction_id", "amount", 5000000),
    ):
        queries["silver_" + source] = (
            f"SELECT channel,count(*),sum({amount}),sum({key}) FROM silver.{fact} "
            f"WHERE cob_dt <= DATE '{cutoff}' GROUP BY 1 ORDER BY 1"
        )
        queries["cdc_" + source] = (
            f"SELECT __cdc_operation,count(*),sum({amount}),sum({key}) FROM bronze.{raw} "
            f"WHERE {key} BETWEEN 1 AND {limit} GROUP BY 1 ORDER BY 1"
        )
    queries["online_current"] = (
        "SELECT payment_channel,count(*),sum(amount) FROM silver.fact_online_transaction_current "
        "WHERE transaction_id BETWEEN 1 AND 5000000 GROUP BY 1 ORDER BY 1"
    )
    queries["risk"] = (
        "SELECT risk_level,count(*),sum(txn_amount) FROM serving.fraud_risk_txn_current "
        "WHERE txn_id BETWEEN 1 AND 12000000 GROUP BY 1 ORDER BY 1"
    )
    queries["day"] = (
        "SELECT channel,count(*),sum(txn_amount) FROM silver.fact_txn_account "
        f"WHERE cob_dt = DATE '{cutoff}' GROUP BY 1 ORDER BY 1"
    )
    return queries


def planning_ms(plan):
    match = re.search(r"Planning: ([0-9.]+)(ns|us|µs|ms|s)\b", plan)
    if not match:
        raise ValueError("Missing Trino planning time")
    return float(match[1]) * {"ns": 1e-6, "us": 0.001, "µs": 0.001, "ms": 1, "s": 1000}[match[2]]


def pin_snapshot(sql, snapshots):
    """Pin a workload query to a retained snapshot without rolling the table back."""
    match = re.search(r" FROM ([a-z_]+\.[a-z_]+) ", sql)
    if not match:
        raise ValueError("Expected one table in the benchmark query")
    version = snapshots["lakehouse." + match[1]]
    if type(version) is not int or version <= 0:
        raise ValueError("Missing or invalid snapshot ID")
    return sql[: match.end(1)] + f" FOR VERSION AS OF {version}" + sql[match.end(1) :]


def read_snapshots(path):
    return {row["table"]: row.get("snapshot_id") for row in json.loads(path.read_text(encoding="utf8"))["tables"]}


def paired(conn, day, repeats, inventories, output):
    """Alternate which layout goes first per round. Match the result on every run."""
    queries = workload(day)
    layouts = [{name: pin_snapshot(sql, read_snapshots(path)) for name, sql in queries.items()} for path in inventories]
    records = [[], []]
    hashes = {}
    for phase in ("elapsed", "plan"):
        for i in range(0 if phase == "elapsed" else 1, repeats + 1):
            for j, name in enumerate(queries):
                for index in (0, 1) if (i + j) % 2 else (1, 0):
                    sql = layouts[index][name]
                    if phase == "elapsed":
                        row = run_query(conn, sql, name, i, hashes)
                        if i:
                            records[index].append(row)
                    else:
                        record = records[index][(i - 1) * len(queries) + j]
                        record["plan_ms"] = explain(conn, sql)
            print(phase, i, flush=True)
    compare(*records)
    output.write_text(json.dumps({"before": records[0], "after": records[1]}, indent=2), encoding="utf8")


def run_query(conn, sql, name, i, hashes):
    c = conn.cursor()
    c.execute(sql)
    rows = c.fetchall()
    digest = hashlib.sha256(json.dumps(rows, default=str).encode()).hexdigest()
    if not rows or hashes.setdefault(name, digest) != digest:
        raise ValueError(f"Empty or inconsistent result for {name}")
    stats = c.stats
    return dict(
        name=name,
        iteration=i,
        rows=sum(r[1] for r in rows),
        sha256=digest,
        ms=stats["elapsedTimeMillis"],
        physical_bytes=stats["physicalInputBytes"],
        cpu_ms=stats["cpuTimeMillis"],
        splits=stats["totalSplits"],
    )


def explain(conn, sql):
    c = conn.cursor()
    c.execute("EXPLAIN ANALYZE " + sql)
    return planning_ms(c.fetchall()[0][0])


def measure(conn, day, repeats, output):
    queries = workload(day)
    records = []
    hashes = {}
    for i in range(repeats + 1):
        for name, sql in queries.items():
            row = run_query(conn, sql, name, i, hashes)
            print(i, name, row["rows"], row["ms"], flush=True)
            if i:
                records.append(row)
    for row in records:
        row["plan_ms"] = explain(conn, queries[row["name"]])
    output.write_text(json.dumps(records, indent=2), encoding="utf8")


def summarize(records):
    result = {}
    for name in sorted({r["name"] for r in records} | {"all"}):
        rows = [r for r in records if name == "all" or r["name"] == name]

        def percentile(field, fraction, rows=rows):
            return sorted(r[field] for r in rows)[math.ceil(fraction * len(rows)) - 1]

        result[name] = [
            percentile("ms", 0.5),
            percentile("ms", 0.95),
            percentile("plan_ms", 0.5),
            sum(r["physical_bytes"] for r in rows),
        ]
    return result


def compare(before, after):
    def index(records):
        return {(r["name"], r["iteration"]): (r["rows"], r["sha256"]) for r in records}

    if not before or len(before) != len(after) or len(index(before)) != len(before) or index(before) != index(after):
        raise ValueError("Result digest, row count or workload mismatch")
    old, new = summarize(before), summarize(after)
    for name, metrics in old.items():
        print(
            name,
            "reduction % [p50, p95, planning p50, input]",
            [round((a - b) * 100 / a, 2) if a else None for a, b in zip(metrics, new[name], strict=True)],
        )


def main():
    import trino

    from scripts.generate_metrics_manifest import trino_credentials

    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("--day", default="2026-12-11")
    parser.add_argument("--port", type=int, default=8453)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument(
        "--pair",
        nargs=2,
        type=Path,
        metavar=("BEFORE", "AFTER"),
        help="Compare two Iceberg inventories via time travel",
    )
    parser.add_argument("--compare", type=Path, help="Previously measured JSON with identical queries")
    parser.add_argument("--threshold", choices=["0B", "1MB", "3MB"])
    args = parser.parse_args()
    if args.repeats < 1 or args.output.exists():
        parser.error("Use a new output path and at least one measured repetition")
    user = "manifest_collector"
    password, ca = trino_credentials(user)
    if not password:
        parser.error("Configure the Trino manifest collector first")
    properties = {"iceberg.parquet_small_file_threshold": args.threshold} if args.threshold else {}
    conn = trino.dbapi.connect(
        host="127.0.0.1",
        port=args.port,
        user=user,
        auth=trino.auth.BasicAuthentication(user, password),
        http_scheme="https",
        verify=ca or True,
        catalog="iceberg",
        session_properties=properties,
    )
    try:
        if args.pair:
            paired(conn, args.day, args.repeats, args.pair, args.output)
            return
        measure(conn, args.day, args.repeats, args.output)
        records = json.loads(args.output.read_text())
        print(summarize(records))
        if args.compare:
            compare(json.loads(args.compare.read_text(encoding="utf8")), records)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
