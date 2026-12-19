"""Read-only Prometheus collector for Spark checkpoint lag, driver health and PostgreSQL WAL."""

import json
import os
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import yaml

if __package__:
    from .measure_cdc_lag import sample
else:
    from measure_cdc_lag import sample


# Only publish a completed scrape. A dead poller must not appear healthy.
class Snapshot:
    value = b"cdc_collector_last_poll_seconds 0\n"


def query_name(topic):
    return "cdc_" + topic.replace(".", "_")


def progress_metrics(directory, topics, now):
    latest = {}
    for file in [directory / "status.json", *directory.glob("*/status.json")]:
        if not file.exists():
            continue
        data = json.loads(file.read_text(encoding="utf8"))
        for row in data["queries"]:
            name = row["name"]
            if name not in latest or data["time"] > latest[name][0]:
                latest[name] = (data["time"], row)
    lines = []
    for name in map(query_name, topics):
        stamp, row = latest.get(name, (0, {}))
        labels = '{query="' + name + '"}'
        active = int(row.get("active", False) and 0 <= now - stamp <= 120)
        lines.append(f"spark_streaming_query_active{labels} {active}")
        lines.append(f"spark_streaming_last_heartbeat_timestamp_seconds{labels} {float(stamp)}")
        if active:
            if "dead_letter_rows" in row:
                lines.append(f"cdc_dead_letter_rows_total{labels} {int(row['dead_letter_rows'])}")
            for metric, field in (
                ("batch_duration_ms", "duration_ms"),
                ("input_rows", "rows"),
                ("processed_rows_per_second", "rows_per_second"),
                ("state_bytes", "state_bytes"),
            ):
                lines.append(f"spark_streaming_{metric}{labels} {float(row[field])}")
    return lines


def kafka_metrics(configs):
    import boto3
    from botocore.config import Config
    from kafka import KafkaConsumer

    client = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        config=Config(connect_timeout=3, read_timeout=5, retries={"max_attempts": 1}),
    )
    consumer = KafkaConsumer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092").split(","),
        group_id=None,
        enable_auto_commit=False,
        request_timeout_ms=15000,
        session_timeout_ms=10000,
    )
    try:
        rows = sample(consumer, client, configs)
    finally:
        consumer.close()
        client.close()
    lines = []
    for name, row in rows.items():
        label = '{query="' + query_name(name) + '"}'
        lines.append(f"cdc_checkpoint_known{label} {int(row['batch'] is not None)}")
        if row["lag"] is not None:
            lines.append(f"spark_streaming_kafka_offsets_behind_latest{label} {row['lag']}")
        lines.append(f"cdc_kafka_end_offsets{label} {row['end']}")
    return lines


def partition_metrics(topics):
    if not topics or any(t["error_code"] for t in topics):
        raise ValueError("Incomplete Kafka metadata")
    parts = [p for t in topics for p in t["partitions"]]
    if not parts:
        raise ValueError("Missing Kafka partitions")
    return [
        f"bank_kafka_partitions {len(parts)}",
        f"bank_kafka_offline_partitions {sum(1 for p in parts if p['leader_id'] < 0 or p['error_code'])}",
        f"bank_kafka_under_replicated {sum(len(p['isr_nodes']) < len(p['replica_nodes']) for p in parts)}",
        f"bank_kafka_min_isr_observed {min(len(p['isr_nodes']) for p in parts)}",
    ]


def cluster_metrics():
    from kafka.admin import KafkaAdminClient

    admin = KafkaAdminClient(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092").split(","), request_timeout_ms=5000
    )
    try:
        return partition_metrics(admin.describe_topics())
    finally:
        admin.close()


def wal_metrics():
    import psycopg2

    conn = psycopg2.connect(
        host="postgres",
        dbname="banking_db",
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=4,
        options="-c statement_timeout=5000 -c default_transaction_read_only=on",
    )
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT slot_name, active, wal_status,
                       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn),
                       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn),
                       safe_wal_size
                FROM pg_replication_slots WHERE database=current_database() AND slot_type='logical'
            """)
            lines = slot_metrics(cursor.fetchall(), os.environ.get("CDC_SLOT_PREFIX", "debezium_"))
            cursor.execute("""
                SELECT (current_setting('synchronous_standby_names') <> '')::int,
                       count(*) FILTER (WHERE state='streaming' AND sync_state IN ('sync','quorum')),
                       max(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)),
                       (current_setting('archive_mode') <> 'off')::int,
                       (SELECT failed_count FROM pg_stat_archiver)
                FROM pg_stat_replication WHERE pid NOT IN
                  (SELECT active_pid FROM pg_replication_slots WHERE slot_type='logical' AND active_pid IS NOT NULL)
            """)
            for name, value in zip(
                ("sync_enabled", "sync_replicas", "replay_lag_bytes", "archive_enabled", "archive_failures_total"),
                cursor.fetchone(),
                strict=True,
            ):
                if value is not None:
                    lines.append(f"bank_pg_{name} {value}")
            return lines
    finally:
        conn.close()


def slot_metrics(rows, prefix):
    lines = []
    count = 0
    for name, active, status, retained, unconfirmed, safe in rows:
        if not name.startswith(prefix):
            continue
        count += 1
        label = '{slot="' + name + '"}'
        healthy = int(active and status in ("reserved", "extended"))
        lines.append(f"cdc_slot_healthy{label} {healthy}")
        for key, value in (("retained", retained), ("unconfirmed", unconfirmed), ("safe", safe)):
            if value is not None:
                lines.append(f"cdc_slot_{key}_bytes{label} {value}")
    return [*lines, f"cdc_slot_count {count}"]


def memory_metrics(directory):
    """Publish the latest verified measurements for each Spark memory trial."""
    lines = []
    for scale in ("daily", "large"):
        for profile in ("baseline", "compact"):
            files = directory.glob(f"bankdrair*-mem{profile}{scale}.json")
            reports = (json.loads(path.read_text(encoding="utf-8")) for path in files)
            report = max(reports, key=lambda item: item["finished"], default=None)
            if not report:
                continue
            labels = f'scale="{scale}",profile="{profile}"'
            fields = ["ok", "finished"]
            if report["ok"]:
                fields.extend(
                    [
                        "seconds",
                        "limit_bytes",
                        "peak_bytes",
                        "working",
                        "anon",
                        "swap",
                        "cpu",
                        "pressure",
                        "oom",
                        "parallel",
                        "slots",
                        "contracts",
                        "reconciled",
                        "transactions",
                        "dags",
                        "samples",
                    ]
                )
                for stage in ("bronze", "silver", "gold", "dbt", "serving"):
                    data = report["stages"][stage]
                    for key in ("working", "anon", "cpu"):
                        lines.append(f'bank_spark_stage_{key}{{{labels},stage="{stage}"}} {float(data[key])}')
            lines.extend(f"bank_spark_lab_{key}{{{labels}}} {float(report[key])}" for key in fields)
    return lines


def io_metrics(directory):
    """Report only the latest completed trial for each isolated mode."""
    lines = []
    for mode in ("base", "tuned", "stress", "fault"):
        reports = (json.loads(path.read_text(encoding="utf-8")) for path in directory.glob(f"bankdrair*-io{mode}.json"))
        report = max(reports, key=lambda row: row["finished"], default=None)
        if not report:
            continue
        fields = ["ok", "finished"]
        if report["ok"]:
            fields.extend(["contracts", "checks", "reconciled", "transactions"])
            if mode == "fault":
                fields.extend(["jdbc_batch", "sync_postgres"])
            else:
                fields.extend(
                    [
                        "dags",
                        "seconds",
                        "bronze",
                        "silver",
                        "gold",
                        "dbt",
                        "serving",
                        "jdbc_apps",
                        "sync_serving_to_postgres",
                        "reconcile_published_data",
                        "peak_bytes",
                        "cpu_seconds",
                    ]
                )
        lines.extend(f'bank_io_{key}{{mode="{mode}"}} {float(report[key])}' for key in fields)
    return lines


def etl_metrics(directory):
    lines = []
    for mode in ("base", "tuned", "stress"):
        paths = list(directory.glob(f"bankdrair*-etl{mode}.json"))
        if not paths:
            continue
        reports = (json.loads(path.read_text(encoding="utf-8")) for path in paths)
        report = max(reports, key=lambda item: item["finished"])
        fields = ["ok", "finished"]
        if report["ok"]:
            fields.extend(
                [
                    "seconds",
                    "silver",
                    "gold",
                    "jobs",
                    "applications",
                    "transactions",
                    "contracts",
                    "checks",
                    "reconciled",
                ]
            )
            if mode != "stress":
                fields.extend(["dags", "tasks", "bronze", "dbt", "serving", "downstream"])
        lines.extend(f'bank_etl_{key}{{mode="{mode}"}} {float(report[key])}' for key in fields)
    return lines


def airflow_ha_metrics(directory):
    paths = list(directory.glob("bankdrair*-airflowha.json"))
    if not paths:
        return []
    report = max((json.loads(path.read_text(encoding="utf-8")) for path in paths), key=lambda item: item["finished"])
    fields = (
        "dags tasks scheduler web worker1 redis normal base downstream elapsed transactions contracts checks reconciled"
    )
    return [
        f"bank_airflow_ha_{key} {float(report[key])}"
        for key in ["ok", "finished", *(fields.split() if report["ok"] else [])]
    ]


def compliance_metrics(directory):
    lines = []
    for action, fields in (
        ("compliance", "tls expires events clear audit_time audit_due transaction_due"),
        ("encryption", "rows size baseline encrypt verify"),
    ):
        path = directory / f"docker-{action}.json"
        if not path.exists():
            continue
        report = json.loads(path.read_text(encoding="utf-8"))
        for key in ["ok", "finished", *(fields.split() if report["ok"] else [])]:
            lines.append(f"bank_{action}_{key} {float(report[key])}")
    return lines


def governance_metrics(directory):
    path = directory / "docker-governance.json"
    if not path.exists():
        return []
    report = json.loads(path.read_text(encoding="utf-8"))
    lines = [f"bank_governance_success {int(report['ok'])}", f"bank_governance_finished {float(report['finished'])}"]
    if report["ok"]:
        for key in (
            "roles",
            "denials",
            "transactions",
            "events",
            "contracts",
            "checks",
            "pg_base",
            "pg_policy",
            "trino_base",
            "trino_policy",
            "source",
            "auditor",
            "silver",
        ):
            if key in report:
                lines.append(f"bank_governance_{key} {float(report[key])}")
    return lines


def recovery_metrics(directory):
    """Read atomic, non-secret reports. Keep only the most recent drill per action."""
    lines = []
    for action in (
        "backup",
        "restore",
        "drill",
        "failover",
        "pitr",
        "haquality",
        "rejoin",
        "kafka",
        "storage",
        "chaos",
    ):
        latest = {}
        for path in directory.glob(f"*-{action}.json"):
            source = "main" if path.name.startswith("docker-") else "lab"
            report = json.loads(path.read_text(encoding="utf8"))
            if report["finished"] > latest.get(source, {}).get("finished", 0):
                latest[source] = report
        for source, report in latest.items():
            labels = f'{{scope="{source}",action="{action}"}}'
            lines.append(f"bank_dr_success{labels} {int(report['ok'])}")
            lines.append(f"bank_dr_finished_seconds{labels} {report['finished']}")
            lines.append(f"bank_dr_duration_seconds{labels} {report['finished'] - report['started']}")
            for key, metric in (
                ("size", "archive_bytes"),
                ("snapshot", "snapshot_seconds"),
                ("rpo", "rpo_seconds"),
                ("rto", "rto_seconds"),
                ("contracts", "contracts"),
                ("reconciled", "reconciled"),
                ("transactions", "transactions"),
                ("cdc_ready", "cdc_ready_seconds"),
                ("database", "database_seconds"),
                ("standby", "standby_seconds"),
                ("online", "online_seconds"),
                ("redundancy", "redundancy_seconds"),
                ("storage_probe", "storage_probe_seconds"),
                ("drained", "drained_seconds"),
                ("streams", "streams"),
                ("objects", "objects_verified"),
                ("heal", "heal_seconds"),
                ("rollback", "rollback_verified"),
                ("quorum", "quorum_verified"),
                ("tables", "tables"),
                ("files", "data_files"),
                ("snapshots", "snapshots"),
                ("manifests", "manifests"),
                ("healthy_query", "healthy_query_seconds"),
                ("degraded_query", "degraded_query_seconds"),
                *(
                    (f"{state}_{op}", f"{state}_{op}_mib_per_second")
                    for state in ("standalone", "healthy", "degraded")
                    for op in ("read", "write")
                ),
                ("election", "election_seconds"),
                ("rejoin", "rejoin_seconds"),
                ("throughput", "events_per_second"),
                ("baseline", "baseline_events_per_second"),
                ("peak", "peak_lag"),
                ("baseline_peak", "baseline_peak_lag"),
                ("rebalance", "rebalance_seconds"),
                ("partitions", "partitions"),
                ("events", "events"),
            ):
                if key in report:
                    lines.append(f"bank_dr_{metric}{labels} {float(report[key])}")
    return lines


def storage_health():
    from urllib.error import HTTPError
    from urllib.request import Request, urlopen

    lines = []
    for op, suffix in (("read", "/read"), ("write", "")):
        request = Request("http://minio:9000/minio/health/cluster" + suffix, method="HEAD")
        try:
            with urlopen(request, timeout=3) as response:
                status = response.status
                headers = response.headers
        except HTTPError as exc:
            if exc.code != 503:
                raise
            status, headers = exc.code, exc.headers
            exc.close()
        lines.append(f'bank_minio_available{{operation="{op}"}} {int(status == 200)}')
        threshold = headers.get("X-Minio-" + op.title() + "-Quorum")
        if threshold is not None:
            lines.append(f'bank_minio_required_drives{{operation="{op}"}} {int(threshold)}')
    return lines


def collect(configs, directory):
    now = time.time()
    topics = [c["topic"] for c in configs]
    if not topics or any(not re.fullmatch(r"[\w.-]+", t) for t in topics):
        raise ValueError("Expected CDC topic names")
    lines = [f"cdc_collector_last_poll_seconds {now}", f"cdc_expected_queries {len(topics)}"]
    sources = [
        ("spark", lambda: progress_metrics(directory, topics, now)),
        ("kafka", lambda: kafka_metrics(configs)),
        ("kafka_cluster", cluster_metrics),
        ("storage", storage_health),
        ("postgres", wal_metrics),
    ]
    if os.getenv("BANK_DAILY_METRICS") == "1":
        if __package__:
            from . import daily_metrics
        else:
            import daily_metrics
        sources.append(("spark_memory", lambda: memory_metrics(Path("/dr"))))
        sources.append(("io_performance", lambda: io_metrics(Path("/dr"))))
        sources.append(("etl_performance", lambda: etl_metrics(Path("/dr"))))
        sources.append(("airflow_ha", lambda: airflow_ha_metrics(Path("/dr"))))
        sources.append(("compliance", lambda: compliance_metrics(Path("/dr"))))
        sources.append(("governance", lambda: governance_metrics(Path("/dr"))))
        sources.append(("recovery", lambda: recovery_metrics(Path("/dr"))))
        sources.extend([("airflow", daily_metrics.airflow_metrics), ("serving", daily_metrics.postgres_metrics)])
    for source, read in sources:
        try:
            lines.extend(read())
        except Exception as exc:  # noqa: BLE001 - keep independent signals alive
            print(f"{source} collector failed: {type(exc).__name__}", flush=True)
            lines.append(f'cdc_collector_up{{source="{source}"}} 0')
        else:
            lines.append(f'cdc_collector_up{{source="{source}"}} 1')
    return ("\n".join(lines) + "\n").encode()


def poll():
    directory = Path(os.getenv("CDC_PROGRESS_DIR", "/progress"))
    configs = [
        yaml.safe_load(p.read_text(encoding="utf8"))["kafka"]
        for p in sorted(Path(os.getenv("CDC_CONFIG_DIR", "/configs")).glob("cdc_*.yml"))
    ]
    while True:
        Snapshot.value = collect(configs, directory)
        time.sleep(20)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        # Local Alertmanager receiver. Never log labels, payloads or credentials.
        if self.path != "/alerts":
            self.send_error(404)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 1048576:
                raise ValueError
            payload = json.loads(self.rfile.read(size))
            status = payload["status"]
            alerts = payload["alerts"]
            if status not in ("firing", "resolved") or not isinstance(alerts, list):
                raise ValueError
            names = sorted({item["labels"]["alertname"] for item in alerts})
            if not names or not all(re.fullmatch(r"[a-zA-Z0-9_:]{1,128}", name) for name in names):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            self.send_error(400)
            return
        print(f"Alertmanager {status} count={len(alerts)} rules={','.join(names)}", flush=True)
        self.send_response(204)
        self.end_headers()

    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(Snapshot.value)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    Thread(target=poll, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 9120), Handler).serve_forever()
