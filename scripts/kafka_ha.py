"""Three-broker Kafka failover drill on a fresh DR restore, without host ports."""

import argparse
import copy
import json
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

from scripts.disaster_recovery import METRICS, atomic, docker, inventory, record, wait_ready
from scripts.dr_stack import start
from scripts.dr_validate import require, spark, sql, validate_data
from scripts.postgres_ha import COUNTS, TABLES, until

NAMES = ("kafka", "kafka2", "kafka3")
BOOTSTRAP = ",".join(name + ":9092" for name in NAMES)
SERVICES = ("postgres", "minio", "zookeeper", "iceberg-rest", "spark-master", "spark-worker-1", *NAMES)
TOPICS = {"postgresql.banking." + k: v for k, v in TABLES.items()} | {"qr.payment.events": "transaction_id"}


def configure(cfg):
    services = cfg["services"]
    pg = services["kafka"]
    prefix = pg["container_name"].removesuffix("-kafka")
    for idx, name in enumerate(NAMES, 1):
        broker = copy.deepcopy(pg)
        broker.update(hostname=name, container_name=prefix + "-" + name, networks={"isolated": {"aliases": [name]}})
        broker["environment"].update(
            KAFKA_BROKER_ID=str(idx),
            KAFKA_ADVERTISED_LISTENERS=f"PLAINTEXT://{name}:9092",
            KAFKA_LISTENERS="PLAINTEXT://0.0.0.0:9092",
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="PLAINTEXT:PLAINTEXT",
            KAFKA_DEFAULT_REPLICATION_FACTOR="3",
            KAFKA_MIN_INSYNC_REPLICAS="2",
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="3",
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="3",
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR="2",
            KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE="false",
            KAFKA_AUTO_CREATE_TOPICS_ENABLE="false",
        )
        if idx > 1:
            key = name + "-data"
            cfg["volumes"][key] = {"name": prefix + "_" + key}
            broker["volumes"] = [dict(type="volume", source=key, target="/var/lib/kafka/data")]
        services[name] = broker
    services["debezium"]["environment"].update(
        BOOTSTRAP_SERVERS=BOOTSTRAP,
        CONNECT_PRODUCER_ACKS="all",
        CONNECT_PRODUCER_ENABLE_IDEMPOTENCE="true",
        CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR="3",
        CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR="3",
        CONNECT_STATUS_STORAGE_REPLICATION_FACTOR="3",
    )
    services["cdc-runtime"]["environment"]["KAFKA_BOOTSTRAP_SERVERS"] = BOOTSTRAP


class SevenStreams:
    bootstrap = BOOTSTRAP

    def worker_cmd(self, *args):
        return ["exec", "-w", "/opt/project", self.worker, "python3", *args]

    def offsets(self, targets=None):
        args = [
            "scripts/measure_cdc_lag.py",
            "--bootstrap",
            self.bootstrap,
            "--require-drained",
            "--timeout",
            "240",
            "--interval",
            "2",
        ]
        for topic, val in (targets or {}).items():
            args.extend(["--min-end", f"{topic}={val}"])
        samples = [json.loads(line)["streams"] for line in docker(*self.worker_cmd(*args)).splitlines()]
        if targets:
            self.peak = max(sum(v["lag"] for v in sample.values()) for sample in samples)
        rows = samples[-1]
        if set(rows) != set(TOPICS) or any(r["batch"] is None or r["lag"] != 0 for r in rows.values()):
            raise ValueError("Uncommitted checkpoint")
        ends = {k: r["end"] for k, r in rows.items()}
        if targets and targets != ends:
            raise ValueError("Unexpected event count")
        return ends

    def probe(self, task, **payload):
        payload["bootstrap"] = self.bootstrap
        cmd = self.worker_cmd("-m", "scripts.kafka_probe", task)
        cmd.insert(1, "-i")
        subprocess.run(["docker", *cmd], input=json.dumps(payload), text=True, check=True, timeout=210)

    def keys(self, start, count):
        expected = {}
        for table, key in TABLES.items():
            rows = sql(
                self.name, "banking_db", f"SELECT {key} FROM {table} ORDER BY {key} LIMIT {count} OFFSET {start}"
            )
            ids = list(map(int, rows.splitlines()))
            if len(set(ids)) != count:
                raise ValueError("Unexpected source size")
            expected["postgresql.banking." + table] = ids
        expected["qr.payment.events"] = list(range(90000000 + start, 90000000 + start + count))
        return expected

    def updates(self, keys, count):
        for offset in range(0, count, 25):
            statements = []
            for table, key in TABLES.items():
                ids = keys["postgresql.banking." + table][offset : offset + 25]
                statements.append(f"UPDATE {table} SET {key}={key} WHERE {key} IN ({','.join(map(str, ids))});")
            sql(self.name, "banking_db", "BEGIN; " + " ".join(statements) + " COMMIT;")
            time.sleep(0.45)

    def query_ids(self):
        status = json.loads(docker("exec", self.runtime, "cat", "/var/run/cdc-progress/main_seven/status.json"))
        runs = {q["name"]: q["run_id"] for q in status["queries"] if q["active"] and q["run_id"]}
        if (
            set(runs) != {"cdc_" + topic.replace(".", "_") for topic in TOPICS}
            or abs(time.time() - status["time"]) > 60
        ):
            raise ValueError("Seven fresh active Spark queries required")
        return runs


class Cluster(SevenStreams):
    def __init__(self, name):
        if not re.fullmatch("bankdr(?:kafka|chaos)[a-z0-9]{2,12}", name):
            raise ValueError("Expected bankdrkafka... isolated restore")
        self.name = name
        self.broker = name + "-kafka"
        self.worker = name + "-spark-worker-1"
        self.runtime = name + "-cdc-runtime"
        self.path = METRICS / (name + "-kafka-state.json")
        labels = docker(
            "volume",
            "inspect",
            "-f",
            '{{index .Labels "bankdr.restore"}}',
            *[name + "_" + v for v in ("postgres-data", "kafka-data", "zookeeper-data", "minio-data", "cdc-progress")],
        ).splitlines()
        if len(set(labels)) != 1 or not re.fullmatch("[0-9a-f]{32}", labels[0]):
            raise ValueError("Expected volumes from one verified restore")
        self.run_id = labels[0]

    def setup(self):
        volumes = docker("volume", "ls", "-q").splitlines()
        if (
            inventory(self.name)
            or self.path.exists()
            or any(self.name + "_" + n + "-data" in volumes for n in NAMES[1:])
        ):
            raise ValueError("Choose an unused restore")
        start(self.name, SERVICES, configure=configure)
        require(sql(self.name, "banking_db", COUNTS) == "1200000|600000|500000", "2.3M transactions")
        atomic(self.path, dict(run=self.run_id, phase="setup"))

    def state(self, phase):
        state = json.loads(self.path.read_text())
        if state["run"] != self.run_id or state["phase"] != phase:
            raise ValueError("Wrong drill or phase")
        return state

    def metadata(self):
        return json.loads(docker(*self.worker_cmd("-m", "scripts.kafka_probe", "metadata")))

    def balance(self):
        self.state("setup")
        parts = assignment(self.metadata())
        print("Reassign", len(parts), "partitions", flush=True)
        begin = time.time()
        cmd = [
            "docker",
            "exec",
            "-i",
            self.broker,
            "sh",
            "-ec",
            "cat >/tmp/ha.json; kafka-reassign-partitions --bootstrap-server kafka:9092 --execute --reassignment-json-file /tmp/ha.json",
        ]
        subprocess.run(
            cmd, input=json.dumps(dict(version=1, partitions=parts)), text=True, check=True, stdout=subprocess.DEVNULL
        )
        until(lambda: ready(self.metadata(), parts, {1, 2, 3}), "all replicas synchronized", 420)
        self.preferred(parts)
        for name in NAMES:
            settings = docker("exec", self.name + "-" + name, "cat", "/etc/kafka/kafka.properties").splitlines()
            require(
                "min.insync.replicas=2" in settings and "unclean.leader.election.enable=false" in settings,
                "safe writes " + name,
            )
        atomic(self.path, dict(run=self.run_id, phase="balanced", parts=parts, rebalance=time.time() - begin))

    def preferred(self, parts):
        docker(
            "exec",
            self.broker,
            "kafka-leader-election",
            "--bootstrap-server",
            "kafka:9092",
            "--election-type",
            "PREFERRED",
            "--all-topic-partitions",
        )
        until(lambda: ready(self.metadata(), parts, {1, 2, 3}, preferred=True), "preferred leaders elected")

    def streams(self):
        self.state("balanced")
        start(self.name, ["debezium", "cdc-runtime"], configure=configure)
        until(
            lambda: sql(self.name, "banking_db", "select count(*) from pg_replication_slots where active") == "3",
            "3 active slots",
        )
        print(self.offsets(), flush=True)

    def load(self, start, count, parts, fail=False):
        expected = self.keys(start, count)
        before = self.offsets()
        ids = self.query_ids()
        require(
            ready(self.metadata(), parts, {1, 2, 3}, True),
            "98 partition snapshot ready" if len(parts) == 98 else "snapshot ready",
        )
        result = {}
        began = time.time()
        with ThreadPoolExecutor(max_workers=3) as pool:
            checkpoint = pool.submit(self.offsets, {k: v + count for k, v in before.items()})
            qr = pool.submit(self.probe, "publish", ids=expected["qr.payment.events"], rate=40)
            pg = pool.submit(self.updates, expected, count)
            if fail:
                time.sleep(5)
                if pg.done() or qr.done() or self.query_ids() != ids:
                    raise RuntimeError("Load must still be active before injection")
                incident = time.time()
                docker("kill", self.victim)
                until(
                    lambda: ready(self.metadata(), parts, {2, 3}), "ISR 2 and available leaders on all partitions", 60
                )
                result["election"] = time.time() - incident
                result["incident"] = incident
            pg.result()
            qr.result()
            result["producing"] = time.time() - began
            after = checkpoint.result()
            result["elapsed"] = time.time() - began
            if fail:
                result["drained"] = time.time() - incident
        self.probe("audit", starts=before, expected=expected)
        require(ids == self.query_ids(), "seven unchanged Spark run IDs")
        require(self.offsets() == after, "stable end offsets")
        result.update(peak=self.peak, events=count * 7, throughput=count * 7 / result["elapsed"])
        print(result, flush=True)
        return result

    def baseline(self):
        state = self.state("balanced")
        self.load(0, 25, state["parts"])
        state["baseline"] = self.load(25, 1000, state["parts"])
        state.update(phase="measured", queries=self.query_ids(), ends=self.offsets())
        atomic(self.path, state)

    def fault(self):
        state = self.state("measured")
        parts = state["parts"]
        node = json.loads(docker("inspect", self.broker))[0]
        self.victim = verify_target(node, self.name)
        require(state["queries"] == self.query_ids() and state["ends"] == self.offsets(), "unchanged baseline")
        try:
            result = self.load(state.get("next_key", 1025), 1000, parts, True)
            require(ready(self.metadata(), parts, {2, 3}), "two brokers serving the new data")
        finally:
            restarted = time.time()
            if docker("inspect", "-f", "{{.State.Status}}", self.victim) == "exited":
                docker("start", self.victim)
        until(lambda: ready(self.metadata(), parts, {1, 2, 3}), "all replicas back in sync", 180)
        result["rejoin"] = time.time() - restarted
        self.preferred(parts)
        wait_ready([self.runtime, self.broker, self.name + "-debezium"])
        require(state["queries"] == self.query_ids(), "no Spark restart after rejoin")
        ends = {k: v + 1000 for k, v in state["ends"].items()}
        require(self.offsets() == ends, "no late duplicate on rejoin")
        state.update(phase="recovered", ends=ends, fault=result)
        atomic(self.path, state)
        print("Fault results", result, flush=True)

    def bronze(self):
        state = self.state("recovered")
        spark(self.worker, "scripts/kafka_bronze.py", json.dumps(state["ends"]), "1000")

    def validate(self):
        state = self.state("recovered")
        self.bronze()
        data = validate_data(self.name, "2026-12-13", "2025-10-10", 2300000)
        require(
            self.query_ids() == state["queries"] and self.offsets() == state["ends"], "no late replay after validation"
        )
        require(ready(self.metadata(), state["parts"], {1, 2, 3}, True), "balanced cluster")
        require(
            sql(
                self.name, "banking_db", "select count(*) from pg_replication_slots where active and wal_status!='lost'"
            )
            == "3",
            "3 active slots",
        )
        baseline = state["baseline"]
        report = state["fault"]
        record(
            "kafka",
            self.name,
            report["incident"],
            True,
            **data,
            **report,
            baseline=baseline["throughput"],
            rebalance=state["rebalance"],
            partitions=len(state["parts"]),
            streams=7,
            baseline_peak=baseline["peak"],
        )
        print(data, flush=True)


def assignment(metadata):
    result = []
    names = {t["name"] for t in metadata}
    if not set(TOPICS).union({"__consumer_offsets", "connect-configs", "connect-offsets", "connect-status"}) <= names:
        raise ValueError("Incomplete restore")
    for t in sorted(metadata, key=lambda t: (t["name"] not in TOPICS, t["name"])):
        if t["error_code"] or not t["partitions"] or (t["name"] in TOPICS and len(t["partitions"]) != 1):
            raise ValueError("Unexpected partitions")
        for p in t["partitions"]:
            if p["replica_nodes"] != [1] or p["isr_nodes"] != [1]:
                raise ValueError("Expected original single broker snapshot")
            result.append(
                dict(
                    topic=t["name"],
                    partition=p["partition_index"],
                    replicas=[1 + (len(result) + i) % 3 for i in range(3)],
                )
            )
    return result


def ready(metadata, parts, live, preferred=False):
    current = {(t["name"], p["partition_index"]): p for t in metadata for p in t["partitions"] if not t["error_code"]}
    if len(current) != len(parts):
        return False
    for part in parts:
        p = current.get((part["topic"], part["partition"]))
        if (
            not p
            or p["error_code"]
            or p["leader_id"] not in live
            or set(p["isr_nodes"]) != live
            or p["replica_nodes"] != part["replicas"]
        ):
            return False
        if preferred and p["leader_id"] != part["replicas"][0]:
            return False
    return True


def verify_target(node, project):
    labels = node["Config"]["Labels"]
    if (
        not re.fullmatch("bankdr(?:kafka|chaos)[a-z0-9]{2,12}", project)
        or labels.get("com.docker.compose.project") != project
        or labels.get("com.docker.compose.service") != "kafka"
        or not node["State"]["Running"]
        or node["HostConfig"]["RestartPolicy"]["Name"] not in ("", "no")
        or list(node["NetworkSettings"]["Networks"]) != [project + "_isolated"]
        or [m.get("Name") for m in node["Mounts"] if m["Destination"] == "/var/lib/kafka/data"]
        != [project + "_kafka-data"]
    ):
        raise ValueError("Refusing to interrupt a broker outside this drill")
    return node["Id"]


def main():
    steps = ("setup", "balance", "streams", "baseline", "fault", "validate")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    parser.add_argument("action", choices=(*steps, "run", "stop"))
    args = parser.parse_args()
    cluster = Cluster(args.project)
    if args.action == "stop":
        services = inventory(args.project)
        for group in (
            ("cdc-runtime", "debezium"),
            ("spark-worker-1", "spark-master", "iceberg-rest"),
            NAMES,
            ("zookeeper", "postgres", "minio"),
        ):
            active = [services[key][0] for key in group if key in services and services[key][1] == "running"]
            if active:
                docker("stop", "-t", "50", *active)
        return
    began = time.time()
    try:
        for action in steps if args.action == "run" else (args.action,):
            print("Running", action, flush=True)
            getattr(cluster, action)()
    except Exception:
        record("kafka", args.project, began, False)
        raise


if __name__ == "__main__":
    main()
