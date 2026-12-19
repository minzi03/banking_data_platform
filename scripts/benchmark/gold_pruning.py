"""Read-only A/B benchmark of two retained Gold snapshots inside an isolated Trino."""

import argparse
import base64
import http.client
import json
import os
import ssl
import statistics
import time
from datetime import date
from pathlib import Path
from urllib.parse import urlsplit

KEYS = {"aml_monitoring": "alert_generated", "fraud_risk_txn": "risk_level"}


def execute(sql):
    # Only the coordinator's loopback endpoint ever receives the credential.
    context = ssl.create_default_context(cafile="/etc/trino/secrets/trino.pem")
    auth = base64.b64encode(("trino:" + os.environ["TRINO_PASSWORD"]).encode()).decode()
    conn = http.client.HTTPSConnection("localhost", 8443, context=context, timeout=120)
    path = "/v1/statement"
    headers = {"Authorization": "Basic " + auth, "X-Trino-User": "trino", "X-Trino-Source": "gold-pruning"}
    rows = []
    started = time.monotonic()
    try:
        while True:
            conn.request("POST" if sql else "GET", path, body=sql, headers=headers)
            response = conn.getresponse()
            if response.status != 200:
                raise RuntimeError(f"Trino HTTP {response.status}")
            page = json.load(response)
            if "error" in page:
                raise RuntimeError(page["error"]["message"])
            rows.extend(page.get("data") or [])
            if "nextUri" not in page:
                stats = page["stats"]
                if stats["state"] != "FINISHED":
                    raise RuntimeError("Incomplete Trino query")
                return rows, dict(
                    ms=round((time.monotonic() - started) * 1000, 2),
                    cpu_ms=stats["cpuTimeMillis"],
                    physical_bytes=stats["physicalInputBytes"],
                    processed_rows=stats["processedRows"],
                    splits=stats["totalSplits"],
                )
            uri = urlsplit(page["nextUri"])
            if not uri.path.startswith("/v1/statement/"):
                raise ValueError("Unexpected Trino cursor")
            path = uri.path + ("?" + uri.query if uri.query else "")
            sql = None
    finally:
        conn.close()


def source(table, snapshot):
    if table not in KEYS or not isinstance(snapshot, int) or snapshot <= 0:
        raise ValueError("Expected a risk table and positive snapshot ID")
    return f"iceberg.gold.{table} FOR VERSION AS OF {snapshot}"


def inventory(table, snapshot, day):
    ref = source(table, snapshot)
    key = KEYS[table]
    # Count actual ranges, not the number of files with matching output rows.
    ranges, _ = execute(f"""SELECT min({key}),max({key}),min(customer_id),max(customer_id),count(*)
        FROM {ref} WHERE cob_dt=DATE '{day}' GROUP BY "$path" ORDER BY 1,2,3,4""")
    return ranges


def candidate_files(ranges, customer, flag):
    """Upper bound using actual per-file values, independent of Iceberg metrics availability."""
    counts = dict(all=len(ranges), flag=0, customer=0, both=0)
    for low, high, first, last, _ in ranges:
        has_flag = low is not None and low <= flag <= high
        has_customer = first is not None and first <= customer <= last
        counts["flag"] += has_flag
        counts["customer"] += has_customer
        counts["both"] += has_flag and has_customer
    return counts


def workload(table, customer, flag):
    key = KEYS[table]
    return {
        "all": "true",
        "flag": f"{key} = {flag}",
        "customer": f"customer_id = {customer}",
        "both": f"{key} = {flag} AND customer_id = {customer}",
    }


def add_probes(cases, candidates, layouts, customers, flag):
    """Probe both ends and the row-weighted median without exporting customer IDs."""
    if len(customers) != 3 or not customers[0] < customers[1] < customers[2]:
        raise ValueError("Expected three distinct ordered customer probes")
    for index, label in enumerate(("low", "median", "high")):
        customer = customers[index]
        name = "customer_" + label
        cases[name] = f"customer_id = {int(customer)}"
        for side, layout in enumerate(layouts):
            candidates[side][name] = candidate_files(layout, customer, flag)["customer"]


def run(table, before, after, day, repeats, stratified=False):
    if before == after or repeats < 2 or repeats % 2:
        raise ValueError("Use different snapshots and a positive even number of measured pairs")
    refs = [source(table, s) for s in (before, after)]
    key = KEYS[table]
    # Choose an observed customer at the top risk level, including sparse cases.
    sample, _ = execute(f"""SELECT {key}, min(customer_id) FROM {refs[0]}
        WHERE cob_dt=DATE '{day}' AND customer_id IS NOT NULL AND {key} IS NOT NULL
        GROUP BY 1 ORDER BY 1 DESC LIMIT 1""")
    if not sample:
        raise ValueError("No risk rows for the selected date")
    flag, customer = map(int, sample[0])
    layouts = [inventory(table, s, day) for s in (before, after)]
    candidates = [candidate_files(layout, customer, flag) for layout in layouts]
    cases = workload(table, customer, flag)
    print("candidate files", candidates, flush=True)
    if stratified:
        probes, _ = execute(f"""SELECT min(customer_id), approx_percentile(customer_id, 0.5), max(customer_id)
            FROM {refs[0]} WHERE cob_dt=DATE '{day}'""")
        add_probes(cases, candidates, layouts, probes[0], flag)
    records = []
    answers = {}
    for i in range(repeats + 1):
        for name, predicate in cases.items():
            for side in (0, 1) if i % 2 == 0 else (1, 0):
                rows, stats = execute(f"""SELECT count(*), sum(txn_amount), to_hex(checksum(txn_id))
                    FROM {refs[side]} WHERE cob_dt=DATE '{day}' AND {predicate}""")
                if len(rows) != 1 or not rows[0][0] or answers.setdefault(name, rows) != rows:
                    raise ValueError(f"Empty or inconsistent results for {table}/{name}")
                if i:
                    records.append(dict(case=name, iteration=i, side=side, **stats))
    print(table, "files", [len(layout) for layout in layouts], flush=True)
    for name in cases:
        metrics = []
        for side in (0, 1):
            group = [r for r in records if r["case"] == name and r["side"] == side]
            metrics.append(
                {
                    k: statistics.median(r[k] for r in group)
                    for k in ("ms", "physical_bytes", "processed_rows", "cpu_ms")
                }
            )
        print(name, answers[name][0][0], metrics, flush=True)
    return dict(
        table=table,
        day=day.isoformat(),
        snapshots=[before, after],
        candidates=candidates,
        matched={name: rows[0][0] for name, rows in answers.items()},
        records=records,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table", choices=KEYS)
    parser.add_argument("before", type=int)
    parser.add_argument("after", type=int)
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--stratified", action="store_true", help="Also probe low, median and high customer IDs")
    parser.add_argument("--repeats", type=int, default=6)
    args = parser.parse_args()
    output = Path("/tmp") / (args.table + "-pruning.json")
    if output.exists():
        parser.error("Archive the previous report before measuring again")
    report = run(**vars(args))
    with output.open("x", encoding="utf8") as f:
        json.dump(report, f)
