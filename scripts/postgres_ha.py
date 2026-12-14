"""Isolated PostgreSQL 15 HA exercise on a verified DR restore. Run with python -m scripts.postgres_ha."""

import argparse
import json
import re
import secrets
import subprocess
import time

from scripts.disaster_recovery import METRICS, atomic, docker, inventory, record
from scripts.dr_stack import start
from scripts.dr_validate import require, validate_data

IMAGE = "postgres:15-alpine"
DATA = "/var/lib/postgresql/data"
SLOTS = ("debezium_card_crm", "debezium_core_banking", "debezium_digital_banking")
TABLES = {
    "core_banking.customer": "customer_id",
    "core_banking.account": "account_id",
    "core_banking.txn_account": "txn_id",
    "card_crm.card": "card_id",
    "card_crm.card_txn": "txn_id",
    "digital_banking.online_transaction": "transaction_id",
}
COUNTS = """select (select count(*) from core_banking.txn_account),
(select count(*) from card_crm.card_txn),(select count(*) from digital_banking.online_transaction)"""
ARCHIVE = "test ! -f /archive/%f && cp %p /archive/%f.tmp && sync /archive/%f.tmp && mv /archive/%f.tmp /archive/%f || cmp -s %p /archive/%f"
OPTIONS = [
    "-c",
    "max_wal_senders=10",
    "-c",
    "max_replication_slots=10",
    "-c",
    "archive_mode=on",
    "-c",
    "archive_timeout=60",
    "-c",
    "archive_command=" + ARCHIVE,
]


def check_project(name):
    if not re.fullmatch("bankdr(?:ha|chaos)[a-z0-9]{2,16}", name):
        raise ValueError("Use a fresh bankdrha... restore")
    return name


def until(check, label, timeout=150):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            print("OK", label, flush=True)
            return
        time.sleep(1)
    raise TimeoutError(label)


class Lab:
    def __init__(self, name):
        self.name = check_project(name)
        self.network = name + "_isolated"
        self.primary = name + "-postgres"
        self.replica = name + "-standby"
        self.pitr = name + "-pitr"
        self.worker = name + "-spark-worker-1"
        self.connect = name + "-debezium"
        self.volume = name + "_postgres-data"
        self.run_id = docker("volume", "inspect", "-f", '{{index .Labels "bankdr.restore"}}', self.volume)
        if not re.fullmatch("[a-f0-9]{32}", self.run_id):
            raise ValueError("Expected DR restore volume")
        self.path = METRICS / (name + "-ha-state.json")

    def sql(self, query, node=None):
        return subprocess.check_output(
            [
                "docker",
                "exec",
                "-i",
                node or self.primary,
                "psql",
                "-XqAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "banking_admin",
                "-d",
                "banking_db",
            ],
            text=True,
            input=query,
            timeout=30,
        ).strip()

    def setup(self):
        if inventory(self.name) or self.path.exists():
            raise ValueError("Use an unused restore")

        def configure(cfg):
            pg = cfg["services"]["postgres"]
            pg["command"] = ["postgres", *OPTIONS]
            for key in ("archive", "seed", "replica", "point"):
                vol = self.name + "_" + key
                if vol in docker("volume", "ls", "-q").splitlines():
                    raise ValueError("Existing HA storage")
                docker("volume", "create", "--label", "bankha=" + self.run_id, vol)
                if key in ("archive", "seed"):
                    cfg["volumes"][key] = {"external": True, "name": vol}
                    pg["volumes"].append(dict(type="volume", source=key, target="/" + key))
                    docker(
                        "run",
                        "--rm",
                        "--network",
                        "none",
                        "-v",
                        vol + ":/mnt",
                        IMAGE,
                        "sh",
                        "-ec",
                        "chown postgres /mnt && chmod 700 /mnt",
                    )

        start(self.name, ["postgres"], configure=configure)
        require(self.sql(COUNTS) == "1200000|600000|500000", "2.3M transactions")
        require(self.sql("show server_version_num").startswith("15"), "PostgreSQL 15")
        docker(
            "exec",
            "-u",
            "postgres",
            self.primary,
            "sh",
            "-ec",
            '''echo 'host replication ha_stream all scram-sha-256' >> "$PGDATA/pg_hba.conf"''',
        )
        secret = secrets.token_hex(32)
        self.sql(
            f"""CREATE ROLE ha_stream LOGIN REPLICATION PASSWORD '{secret}';
        SELECT pg_reload_conf();
        CREATE SCHEMA ha_drill;
        CREATE TABLE ha_drill.marker (id text primary key, created timestamptz default clock_timestamp());
        CREATE TABLE ha_drill.guard (epoch bigint primary key, fenced boolean not null default false);
        INSERT INTO ha_drill.guard VALUES (0);
        CREATE FUNCTION ha_drill.changed() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
        BEGIN UPDATE ha_drill.guard SET epoch=epoch+1 WHERE NOT fenced;
        IF NOT FOUND THEN RAISE EXCEPTION 'CDC writes fenced' USING ERRCODE='HA001'; END IF;
        RETURN NULL; END $$;"""
            + "".join(
                f"CREATE TRIGGER ha_changed AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON {table} FOR EACH STATEMENT EXECUTE FUNCTION ha_drill.changed();"
                for table in TABLES
            )
        )
        docker(
            "exec",
            "-u",
            "postgres",
            self.primary,
            "sh",
            "-ec",
            "pg_basebackup -U banking_admin -D /seed -X stream --checkpoint=fast && pg_verifybackup /seed",
        )
        self.copy("replica", "touch /mnt/standby.signal")
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "-i",
                "--network",
                "none",
                "-v",
                self.name + "_replica:/mnt",
                IMAGE,
                "sh",
                "-ec",
                "umask 077; cat > /mnt/ha.pass; chown postgres /mnt/ha.pass",
            ],
            input=f"postgres:5432:replication:ha_stream:{secret}\n",
            text=True,
            check=True,
        )
        self.launch(
            "replica",
            self.replica,
            self.network,
            OPTIONS
            + [
                "-c",
                f"primary_conninfo=host=postgres user=ha_stream application_name=ha_replica passfile={DATA}/ha.pass",
            ],
        )
        until(lambda: self.streaming("async"), "standby streaming")
        self.sql("ALTER SYSTEM SET synchronous_standby_names='FIRST 1 (ha_replica)'; SELECT pg_reload_conf();")
        until(lambda: self.streaming("sync"), "synchronous replication")
        atomic(self.path, dict(run=self.run_id, phase="setup"))

    def streaming(self, state):
        return (
            self.sql(
                f"select count(*) from pg_stat_replication where application_name='ha_replica' and state='streaming' and sync_state='{state}'"
            )
            == "1"
        )

    def copy(self, key, extra):
        docker(
            "run",
            "--rm",
            "--network",
            "none",
            "-v",
            self.name + "_seed:/seed:ro",
            "-v",
            self.name + "_" + key + ":/mnt",
            IMAGE,
            "sh",
            "-ec",
            'test -z "$(ls -A /mnt)"; cp -a /seed/. /mnt/; chown postgres /mnt; chmod 700 /mnt; ' + extra,
        )

    def launch(self, key, node, network, options):
        docker(
            "run",
            "-d",
            "--name",
            node,
            "--network",
            network,
            "--label",
            "bankha=" + self.run_id,
            "-v",
            self.name + "_" + key + ":" + DATA,
            "-v",
            self.name + "_archive:/archive" + (":ro" if key == "point" else ""),
            IMAGE,
            "postgres",
            *options,
        )

    def state(self, phase):
        info = json.loads(self.path.read_text())
        if info["phase"] != phase or info["run"] != self.run_id:
            raise ValueError("Unexpected restore or phase")
        return info

    def point(self):
        self.state("setup")
        self.sql("INSERT INTO ha_drill.marker(id) VALUES ('keep'); SELECT pg_create_restore_point('ha_before_delete');")
        incident = time.time()
        self.sql("DELETE FROM ha_drill.marker WHERE id='keep'; INSERT INTO ha_drill.marker(id) VALUES ('unwanted');")
        require(self.sql("select id from ha_drill.marker") == "unwanted", "delete injected")
        wal = self.sql("select pg_walfile_name(pg_current_wal_insert_lsn())")
        self.sql("SELECT pg_switch_wal();")
        until(lambda: self.sql(f"select (pg_stat_file('/archive/{wal}',true)).size=16777216") == "t", "WAL archived")
        self.copy("point", "touch /mnt/recovery.signal")
        self.launch(
            "point",
            self.pitr,
            "none",
            OPTIONS[:4]
            + [
                "-c",
                "archive_mode=off",
                "-c",
                "restore_command=cp /archive/%f %p",
                "-c",
                "recovery_target_name=ha_before_delete",
                "-c",
                "recovery_target_action=promote",
            ],
        )
        until(
            lambda: (
                subprocess.call(
                    ["docker", "exec", self.pitr, "pg_isready", "-U", "banking_admin", "-d", "banking_db"],
                    stdout=subprocess.DEVNULL,
                )
                == 0
            ),
            "PITR ready",
        )
        until(lambda: self.sql("select not pg_is_in_recovery()", self.pitr) == "t", "PITR promoted")
        require(self.sql("select id from ha_drill.marker", self.pitr) == "keep", "restored only pre-delete marker")
        require(self.sql(COUNTS, self.pitr) == "1200000|600000|500000", "PITR transaction counts")
        result = dict(rto=time.time() - incident, transactions=2300000)
        record("pitr", self.name, incident, True, **result)
        print(result)
        docker("stop", self.pitr)

    def worker_python(self, *args):
        return docker("exec", "-w", "/opt/project", self.worker, "python3", *args)

    def offsets(self, previous=None):
        args = ["scripts/measure_cdc_lag.py", "--require-drained", "--timeout", "240", "--interval", "2"]
        for topic, end in (previous or {}).items():
            args.extend(["--min-end", f"{topic}={end + 1}"])
        rows = json.loads(self.worker_python(*args).splitlines()[-1])["streams"]
        return verify_offsets(rows, previous)

    def probe(self, previous):
        self.sql(
            "BEGIN; "
            + " ".join(
                f"UPDATE {table} SET {key}={key} WHERE {key}=(SELECT min({key}) FROM {table});"
                for table, key in TABLES.items()
            )
            + " COMMIT;"
        )
        self.worker_python("scripts/qr_payment_producer.py", "--bootstrap", "kafka:9092", "--count", "1")
        return self.offsets(previous)

    def barrier(self):
        self.state("setup")
        until(self.slots, "3 logical slots active")
        before = self.offsets()
        print("Baseline", before, flush=True)
        ends = self.probe(before)
        print("Before failover", ends, flush=True)
        # The shared guard row serializes the cut with in-flight changes to the six source tables.
        epoch = self.sql("UPDATE ha_drill.guard SET fenced=true RETURNING epoch")
        self.sql("""DO $guard$ BEGIN
            UPDATE core_banking.customer SET customer_id=customer_id
            WHERE customer_id=(SELECT min(customer_id) FROM core_banking.customer);
            RAISE EXCEPTION 'write fence bypassed';
            EXCEPTION WHEN SQLSTATE 'HA001' THEN NULL; END $guard$;""")
        print("OK rejected concurrent source write", flush=True)
        lsn = self.sql("SELECT pg_current_wal_insert_lsn()")
        self.sql(
            " ".join(
                f"update cdc_health.pulse_{name} set last_tick=clock_timestamp();"
                for name in ("core", "card", "digital")
            )
        )
        until(
            lambda: (
                self.sql(f"select count(*) from pg_replication_slots where active and confirmed_flush_lsn>='{lsn}'")
                == "3"
            ),
            "all slots acknowledged WAL barrier",
            240,
        )
        require(self.offsets() == ends, "stable offsets")
        require(self.sql("SELECT epoch FROM ha_drill.guard WHERE fenced") == epoch, "CDC write barrier")
        atomic(self.path, dict(run=self.run_id, phase="ready", epoch=epoch, ends=ends, lsn=lsn))

    def slots(self):
        return self.sql(
            "select slot_name from pg_replication_slots where active and wal_status!='lost' order by slot_name"
        ).splitlines() == list(SLOTS)

    def failover(self):
        self.promote()
        self.resume()

    def promote(self, interrupt=None):
        info = self.state("ready")
        primary, standby, connect = json.loads(docker("inspect", self.primary, self.replica, self.connect))
        for node, vol in ((primary, self.volume), (standby, self.name + "_replica")):
            require([m.get("Name") for m in node["Mounts"] if m["Destination"] == DATA] == [vol], "isolated PGDATA")
        for node in (primary, standby, connect):
            require(
                list(node["NetworkSettings"]["Networks"]) == [self.network]
                and node["State"]["Running"]
                and node["HostConfig"]["RestartPolicy"]["Name"] in ("", "no"),
                "isolated without restart",
            )
        require(standby["Config"]["Labels"]["bankha"] == self.run_id, "standby identity")
        require(self.streaming("sync") and self.slots() and self.sql("show synchronous_commit") == "on", "sync primary")
        require(self.sql("select pg_is_in_recovery()", self.replica) == "t", "standby in recovery")
        require(self.sql("select epoch from ha_drill.guard where fenced") == info["epoch"], "no unacknowledged writes")
        require(self.offsets() == info["ends"], "no pending Kafka changes")
        # Commit a final marker with synchronous remote flush, then cut power without a checkpoint.
        self.sql("INSERT INTO ha_drill.marker(id) VALUES ('last_ack')")
        incident = time.time()
        if interrupt is None:
            docker("kill", primary["Id"])
        else:
            interrupt(primary["Id"], incident)
        require(docker("inspect", "-f", "{{.State.Status}}", primary["Id"]) == "exited", "fenced primary")
        # Remove only this disposable container, retaining the original data volume.
        docker("rm", primary["Id"])
        until(
            lambda: self.sql("select pg_last_wal_receive_lsn()=pg_last_wal_replay_lsn()", self.replica) == "t",
            "received WAL replayed",
        )
        require(
            self.sql("select count(*) from ha_drill.marker where id='last_ack'", self.replica) == "1",
            "last acknowledged commit",
        )
        check_epoch(info["epoch"], self.sql("SELECT epoch FROM ha_drill.guard WHERE fenced", self.replica))
        require(self.sql("select pg_promote(true,20)", self.replica) == "t", "promoted")
        # Keep the writable DNS alias offline until all three PG15 slots exist.
        for slot in SLOTS:
            self.sql(f"SELECT pg_create_logical_replication_slot('{slot}','pgoutput')", self.replica)
        docker("network", "disconnect", self.network, self.replica)
        docker("network", "connect", "--alias", "postgres", self.network, self.replica)
        docker("rename", self.replica, self.primary)
        self.sql("UPDATE ha_drill.guard SET fenced=false; INSERT INTO ha_drill.marker(id) VALUES ('after_promotion')")
        self.worker_python("-c", "import socket;socket.create_connection(('postgres',5432),5).close()")
        info.update(phase="promoted", incident=incident, rto=time.time() - incident, rpo=0)
        atomic(self.path, info)
        print("Database RTO", info["rto"], flush=True)
        docker("restart", "-t", "5", self.connect)

    def resume(self):
        info = self.state("promoted")
        until(self.slots, "Debezium resumed", 120)
        resumed = time.time() - info["incident"]
        ends = self.probe(info["ends"])
        drained = time.time() - info["incident"]
        require(self.sql(COUNTS) == "1200000|600000|500000", "post-failover transaction counts")
        require(self.slots(), "all slots still active")
        require(self.offsets() == ends, "stable after recovery")
        info.update(phase="drained", ends=ends, cdc_ready=resumed, drained=drained)
        atomic(self.path, info)
        record(
            "failover",
            self.name,
            info["incident"],
            True,
            rto=info["rto"],
            rpo=info["rpo"],
            cdc_ready=resumed,
            drained=drained,
            streams=7,
            transactions=2300000,
        )
        print(info, flush=True)

    def validate(self):
        self.state("drained")
        began = time.time()
        result = validate_data(self.name, "2026-12-13", "2025-10-10", 2300000)
        require(self.slots(), "CDC active after validation")
        require(self.offsets() == self.state("drained")["ends"], "no duplicate replay during validation")
        record("haquality", self.name, began, True, **result)
        print(result)

    def rejoin(self, *, publish=True):
        """Re-seed a clean standby on the promoted timeline. Never boot the stale primary."""
        self.state("drained")
        began = time.time()
        vol = self.name + "_rejoin"
        if vol not in docker("volume", "ls", "-q").splitlines():
            docker("volume", "create", "--label", "bankha=" + self.run_id, vol)
        if docker("volume", "inspect", "-f", '{{index .Labels "bankha"}}', vol) != self.run_id:
            raise ValueError("Rejoin volume identity mismatch")
        password = docker("exec", "-u", "postgres", self.primary, "cat", DATA + "/ha.pass")
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "-i",
                "--network",
                self.network,
                "-v",
                vol + ":/mnt",
                IMAGE,
                "sh",
                "-ec",
                """test -z "$(ls -A /mnt)"
chown postgres /mnt
chmod 700 /mnt
umask 077
cat >/tmp/ha.pass
chown postgres /tmp/ha.pass
PGPASSFILE=/tmp/ha.pass gosu postgres pg_basebackup -U ha_stream -h postgres -D /mnt -X stream --checkpoint=fast
pg_verifybackup /mnt
touch /mnt/standby.signal""",
            ],
            input=password + "\n",
            text=True,
            check=True,
        )
        self.launch(
            "rejoin",
            self.replica,
            self.network,
            OPTIONS
            + [
                "-c",
                f"primary_conninfo=host=postgres user=ha_stream application_name=ha_replica passfile={DATA}/ha.pass",
            ],
        )
        until(lambda: self.streaming("async"), "replacement standby")
        self.sql("ALTER SYSTEM SET synchronous_standby_names='FIRST 1 (ha_replica)'; SELECT pg_reload_conf();")
        until(lambda: self.streaming("sync"), "synchronous protection restored")
        self.sql("insert into ha_drill.marker(id) values ('rejoined')")
        until(
            lambda: self.sql("select count(*) from ha_drill.marker where id='rejoined'", self.replica) == "1",
            "new commit replayed",
        )
        require(self.sql(COUNTS, self.replica) == "1200000|600000|500000", "standby counts")
        require(self.slots(), "upstream logical slots active")
        if publish:
            record("rejoin", self.name, began, True)
        print("Rejoin seconds", time.time() - began)


def verify_offsets(rows, previous):
    expected = {"postgresql.banking." + name for name in TABLES} | {"qr.payment.events"}
    if set(rows) != expected or any(r["lag"] != 0 or r["batch"] is None for r in rows.values()):
        raise ValueError("Missing topic or uncommitted Spark checkpoint")
    ends = {k: r["end"] for k, r in rows.items()}
    if previous is not None and ends != {k: v + 1 for k, v in previous.items()}:
        raise ValueError("Missing or duplicate probe event")
    return ends


def check_epoch(expected, actual):
    if not expected or actual != expected:
        raise ValueError("CDC gap possible. Keep the writer offline and reconcile before resuming.")


SERVICES = ["minio", "zookeeper", "kafka", "iceberg-rest", "spark-master", "spark-worker-1", "debezium", "cdc-runtime"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=check_project)
    parser.add_argument(
        "action", choices=("run", "setup", "point", "barrier", "failover", "rejoin", "validate", "stop")
    )
    args = parser.parse_args()
    lab = Lab(args.project)
    if args.action == "stop":
        # Stop only the isolated drill. Retain the data and all WAL for inspection.
        active = set(docker("ps", "--format", "{{.Names}}").splitlines())
        for group in (
            ["cdc-runtime", "debezium"],
            ["spark-worker-1", "spark-master", "iceberg-rest"],
            ["kafka", "minio"],
            ["zookeeper", "postgres"],
            ["standby", "pitr"],
        ):
            names = [lab.name + "-" + s for s in group if lab.name + "-" + s in active]
            if names:
                docker("stop", "-t", "45", *names)
        return
    phases = ["setup", "point", "barrier", "failover", "rejoin", "validate"] if args.action == "run" else [args.action]
    for action in phases:
        began = time.time()
        metric = {"point": "pitr", "validate": "haquality", "barrier": "preflight"}.get(action, action)
        print("Running", action, flush=True)
        try:
            getattr(lab, action)()
            if action == "setup":
                start(lab.name, SERVICES)
        except Exception:
            record(metric, lab.name, began, False)
            raise


if __name__ == "__main__":
    main()
