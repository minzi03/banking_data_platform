"""Append one synthetic ICT business day to the local PostgreSQL demo sources."""

from __future__ import annotations

import argparse
import os
import subprocess
from datetime import date, datetime, time, timedelta

from data_generator.append_day import TABLES

LOCK = 87532013
DEFAULT_ROWS = 23000


def split_rows(total):
    if not 10000 <= total <= 30000:
        raise ValueError("Expected 10000 to 30000 transactions per day")
    core, card = total * 12 // 23, total * 6 // 23
    return core, card, total - core - card


def bounds(day):
    start = datetime.combine(day, time.min) - timedelta(hours=7)
    return start, start + timedelta(days=1)


def append_table(cur, table, day, size):
    key, event, _ = TABLES[table]
    start, end = bounds(day)
    cur.execute(f"SELECT max({event}), max({key}) FROM {table}")
    newest, high = cur.fetchone()
    if not newest or not start - timedelta(days=1) <= newest < start:
        raise ValueError(f"{table} must end on the preceding ICT day")
    # Rotate the sample without assuming contiguous IDs. The final transaction
    # arrives out of event-time order, still inside the same business day.
    shift = day.toordinal() * size % max(high - size, 1)
    reference = ", 'reference_number', 'CDN' || lpad(new_id::text, 10, '0')" if table == "card_crm.card_txn" else ""
    cur.execute(
        f"""
        WITH sample AS (
            SELECT s, row_number() OVER (ORDER BY {key}) AS n
            FROM {table} s WHERE {key} > %s ORDER BY {key} LIMIT %s
        ), batch AS (
            SELECT s, %s+n AS new_id,
                   %s::timestamp + CASE WHEN n=%s THEN interval '5 minutes'
                     ELSE ((n*7919) %% 86400) * interval '1 second' END AS ts
            FROM sample
        )
        INSERT INTO {table}
        SELECT generated.* FROM batch CROSS JOIN LATERAL jsonb_populate_record(s, jsonb_build_object(
            '{key}', new_id, '{event}', ts, 'created_ts', ts, 'last_updated', %s::timestamp
            {reference})) AS generated ORDER BY new_id
        """,
        (shift, size, high, start, size, end),
    )
    if cur.rowcount != size:
        raise ValueError(f"Insufficient seed rows in {table}")


def change_dimensions(cur, day):
    _, end = bounds(day)
    for table, key, assignment in [
        (
            "core_banking.customer",
            "customer_id",
            "customer_segment=CASE WHEN customer_segment='VIP' THEN 'RETAIL' ELSE 'VIP' END",
        ),
        ("core_banking.account", "account_id", "balance=balance+1"),
        ("card_crm.card", "card_id", "credit_limit=credit_limit+1"),
        ("core_banking.loan", "loan_id", "outstanding_balance=greatest(0,outstanding_balance-1)"),
    ]:
        eligible = {"card_id": "WHERE card_type='CREDIT'", "loan_id": "WHERE outstanding_balance>1"}.get(key, "")
        cur.execute(
            f"UPDATE {table} SET {assignment},last_updated=%s WHERE {key} IN "
            f"(SELECT {key} FROM {table} {eligible} ORDER BY {key} LIMIT 10)",
            (end - timedelta(seconds=1),),
        )
        if cur.rowcount != 10:
            raise ValueError(f"Insufficient dimension rows in {table}")


def delete_probe(cur, day):
    # Only delete the row just inserted. Never reuse a real transaction key.
    probe = -day.toordinal()
    cur.execute(
        """INSERT INTO digital_banking.online_transaction
           SELECT (jsonb_populate_record(t,jsonb_build_object('transaction_id',%s))).*
           FROM (SELECT x AS t FROM digital_banking.online_transaction x ORDER BY transaction_id DESC LIMIT 1) seed""",
        (probe,),
    )
    if cur.rowcount != 1:
        raise ValueError("Missing probe template")
    cur.execute("DELETE FROM digital_banking.online_transaction WHERE transaction_id=%s", (probe,))


def generate(conn, day, total=DEFAULT_ROWS):
    sizes = split_rows(total)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK,))
        cur.execute(
            """CREATE TABLE IF NOT EXISTS opslakehouse.demo_day (
                cob_dt date PRIMARY KEY, transactions integer NOT NULL, qr_sent boolean NOT NULL DEFAULT false
            )"""
        )
        cur.execute("SELECT transactions FROM opslakehouse.demo_day WHERE cob_dt=%s", (day,))
        prior = cur.fetchone()
        if prior:
            if prior[0] != total:
                raise ValueError("Previously committed day has a different transaction count")
            return False
        cur.execute("LOCK TABLE " + ", ".join(TABLES) + " IN SHARE ROW EXCLUSIVE MODE")
        for table, size in zip(TABLES, sizes, strict=True):
            append_table(cur, table, day, size)
        change_dimensions(cur, day)
        delete_probe(cur, day)
        cur.execute("INSERT INTO opslakehouse.demo_day(cob_dt,transactions) VALUES (%s,%s)", (day, total))
    return True


def publish_pending(conn, day, worker):
    with conn, conn.cursor() as cur:
        cur.execute("SELECT qr_sent FROM opslakehouse.demo_day WHERE cob_dt=%s FOR UPDATE", (day,))
        if cur.fetchone()[0]:
            return
        subprocess.run(
            [
                "/usr/bin/docker",
                "exec",
                "-w",
                "/opt/project",
                worker,
                "python3",
                "-m",
                "data_generator.daily_qr",
                day.isoformat(),
            ],
            check=True,
            timeout=180,
        )
        cur.execute("UPDATE opslakehouse.demo_day SET qr_sent=true WHERE cob_dt=%s", (day,))


def main():
    import psycopg2

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    parser.add_argument("--rows", type=int, default=DEFAULT_ROWS)
    parser.add_argument("--qr-worker", choices=["banking-spark-worker-1"])
    args = parser.parse_args()
    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ.get("POSTGRES_DB", "banking_db"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        inserted = generate(conn, args.day, args.rows)
        print(args.day, "inserted" if inserted else "already committed", split_rows(args.rows), flush=True)
        if args.qr_worker:
            publish_pending(conn, args.day, args.qr_worker)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
