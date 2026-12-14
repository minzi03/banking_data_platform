"""Bounded daily Airflow and PostgreSQL metrics for the Docker operations dashboard."""

import os
from contextlib import closing
from datetime import date, timedelta

# Deadlines are hours after ICT midnight following the business date.
DEADLINES = {
    "daily_demo_source": 2,
    "bronze_core_banking_dag": 4,
    "bronze_card_crm_dag": 4,
    "bronze_digital_banking_dag": 4,
    "bronze_sftp_files_dag": 4,
    "silver_all_dag": 6,
    "gold_all_dag": 7,
    "dbt_serving_publish": 8,
    "dbt_data_quality": 10,
    "ops_data_quality_dag": 10,
    "ops_contract_validation_dag": 11,
    "ops_quarantine_dag": 11,
    "ops_schema_drift_dag": 11,
    "ops_pii_masking_daily_dag": 11,
    "ops_eod_reconciliation_dag": 23,
    "ops_serving_sync_dag": 25,
}


def connect(database):
    import psycopg2

    return psycopg2.connect(
        host="postgres",
        dbname=database,
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=4,
        options="-c statement_timeout=5000 -c default_transaction_read_only=on",
    )


def due_day(now, hours):
    return (now - timedelta(hours=hours, days=1)).date()


def airflow_metrics():
    with closing(connect(os.environ.get("AIRFLOW_DB", "airflow"))) as conn, conn.cursor() as cur:
        cur.execute("SELECT now() AT TIME ZONE 'Asia/Ho_Chi_Minh'")
        now = cur.fetchone()[0]
        cur.execute(
            """SELECT DISTINCT ON (dag_id) dag_id, state, (data_interval_start AT TIME ZONE 'Asia/Ho_Chi_Minh')::date
                       FROM dag_run WHERE dag_id=ANY(%s) AND run_type='scheduled'
                       ORDER BY dag_id, execution_date DESC""",
            (list(DEADLINES),),
        )
        latest = {name: (state, day) for name, state, day in cur.fetchall()}
        cur.execute(
            """SELECT dag_id, (data_interval_start AT TIME ZONE 'Asia/Ho_Chi_Minh')::date
                       FROM dag_run WHERE state='success' AND run_type='scheduled' AND dag_id=ANY(%s)
                       AND data_interval_start >= now() - interval '4 days'""",
            (list(DEADLINES),),
        )
        completed = set(cur.fetchall())
        cur.execute("SELECT key FROM variable WHERE key='banking_demo_first_day'")
        demo = cur.fetchone()
        cur.execute("SELECT count(*) FROM import_error")
        lines = [f"bank_airflow_import_errors {cur.fetchone()[0]}"]
        cur.execute(
            "SELECT count(*) FROM job WHERE job_type='SchedulerJob' AND state='running' AND latest_heartbeat>now()-interval '2 minutes'"
        )
        lines.append(f"bank_scheduler_alive {int(cur.fetchone()[0] > 0)}")
        cur.execute("""SELECT coalesce(extract(epoch FROM max(end_date)),0)
                       FROM dag_run WHERE dag_id='cdc_consolidation_pipeline' AND state='success'""")
        lines.append(f"bank_consolidation_last_success_seconds {cur.fetchone()[0]}")
        for name, hours in DEADLINES.items():
            first = os.environ.get("BANKING_FIRST_COB_DT")
            if name == "daily_demo_source":
                if not demo:
                    continue
                if first:
                    first = (date.fromisoformat(first) + timedelta(days=1)).isoformat()
            due = due_day(now, hours)
            overdue = (not first or due.isoformat() >= first) and (name, due) not in completed
            state, day = latest.get(name, (None, None))
            failed = state == "failed" and (not first or (day and day.isoformat() >= first))
            lines.extend(
                [
                    f'airflow_dag_run_state{{dag_id="{name}",state="failed"}} {int(bool(failed))}',
                    f'bank_daily_overdue{{dag_id="{name}"}} {int(overdue)}',
                ]
            )
        return lines


def postgres_metrics():
    with closing(connect("banking_db")) as conn, conn.cursor() as cur:
        cur.execute("""SELECT relname,n_live_tup,n_dead_tup,pg_total_relation_size(relid),
                     coalesce(extract(epoch FROM last_autovacuum),0),autovacuum_count
                     FROM pg_stat_user_tables WHERE schemaname='serving' AND relname IN
                     ('fraud_risk_txn_current','aml_monitoring_current')""")
        lines = []
        for name, *values in cur.fetchall():
            for field, value in zip(
                ("live_rows", "dead_rows", "bytes", "last_autovacuum_seconds", "autovacuum_count"), values, strict=True
            ):
                lines.append(f'bank_pg_{field}{{table="{name}"}} {value}')
        cur.execute("SELECT wal_bytes,now() AT TIME ZONE 'Asia/Ho_Chi_Minh' FROM pg_stat_wal")
        wal, now = cur.fetchone()
        lines.append(f"bank_pg_wal_bytes_total {wal}")
        first = os.environ.get("BANKING_FIRST_COB_DT")

        def due(hours):
            return int(not first or due_day(now, hours) >= date.fromisoformat(first))

        lines.extend([f"bank_serving_due {due(25)}", f"bank_contracts_due {due(11)}", f"bank_dq_due {due(10)}"])

        def reference(hours):
            expected = due_day(now, hours)
            return max(expected, date.fromisoformat(first)) if first else expected

        cur.execute("SELECT to_regclass('serving._sync_state')")
        if cur.fetchone()[0]:
            cur.execute(
                """SELECT count(*), coalesce(sum(row_count),0) FROM serving._sync_state
                          WHERE cob_dt >= %s AND relation_id=to_regclass(target_name)""",
                (reference(25),),
            )
            ready, count = cur.fetchone()
        else:
            ready, count = 0, 0
        lines.extend([f"bank_serving_ready_tables {ready}", f"bank_serving_rows {count}"])
        cur.execute(
            """SELECT dataset_id, actual_value FROM opslakehouse.contract_validation_log
                      WHERE cob_dt=%s AND check_name='row_count'""",
            (reference(11),),
        )
        counts = dict(cur.fetchall())
        for fact in ("txn_account", "card_txn", "online_transaction"):
            value = counts.get(f"banking.fact_{fact}_silver")
            rows = int(value) if value and value.isdigit() else 0
            lines.append(f'bank_partition_rows{{table="fact_{fact}"}} {rows}')
        for table, field, hours in [("data_quality_log", "dq", 10), ("contract_validation_log", "contracts", 11)]:
            cur.execute(
                f"""SELECT count(*) FILTER (WHERE check_status='FAIL'),count(*)
                FROM opslakehouse.{table} WHERE cob_dt=%s""",
                (reference(hours),),
            )
            failed, total = cur.fetchone()
            lines.extend(
                [f'bank_checks_failed{{layer="{field}"}} {failed}', f'bank_checks_total{{layer="{field}"}} {total}']
            )
        return lines
