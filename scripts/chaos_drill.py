"""Exercise simultaneous PostgreSQL, Kafka and MinIO loss on a fresh isolated restore."""

import argparse
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor

from scripts import kafka_ha as kafka
from scripts import minio_ha as storage
from scripts import postgres_ha as pg
from scripts.disaster_recovery import METRICS, atomic, docker, inventory, record
from scripts.dr_stack import start
from scripts.dr_validate import require, spark, sql, validate_data


def configure(cfg):
    kafka.configure(cfg)
    storage.configure(cfg)


class Drill:
    def __init__(self, name):
        if not re.fullmatch("bankdrchaos[a-z0-9]{2,12}", name):
            raise ValueError("Expected a new bankdrchaos... project")
        self.name = name
        self.pg = pg.Lab(name)
        self.kafka = kafka.Cluster(name)
        self.store = storage.Storage(name)
        if self.kafka.run_id != self.store.run_id or self.pg.run_id != self.kafka.run_id:
            raise ValueError("Mixed restore volumes")
        self.path = METRICS / (name + "-chaos-state.json")

    def setup(self):
        extra = {self.name + "_" + key for key in (*storage.STORES, "kafka2-data", "kafka3-data")}
        if extra.intersection(docker("volume", "ls", "-q").splitlines()) or self.path.exists():
            raise ValueError("Use a fresh restore")
        self.pg.setup()
        start(self.name, ["zookeeper", "seed", *storage.STORES], configure=configure)
        start(self.name, ["minio", "spark-master", "spark-worker-1", *kafka.NAMES], configure=configure)
        for component in (self.store, self.kafka):
            atomic(component.path, dict(run=self.pg.run_id, phase="setup"))

    def replicate(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            copy = pool.submit(self.store.mirror)
            self.kafka.balance()
            copy.result()

    def streams(self):
        self.store.state("verified")
        parts = self.kafka.state("balanced")["parts"]
        require(kafka.ready(self.kafka.metadata(), parts, {1, 2, 3}, True), "all Kafka replicas in sync")
        start(self.name, ["iceberg-rest", "debezium", "cdc-runtime"], configure=configure)
        pg.until(self.pg.slots, "three logical replication slots")
        self.kafka.offsets()
        self.kafka.query_ids()

    def baseline(self):
        self.kafka.baseline()
        self.pg.barrier()

    def state(self, phase):
        data = json.loads(self.path.read_text())
        if data["run"] != self.pg.run_id or data["phase"] != phase:
            raise ValueError("Unexpected chaos phase or restore")
        return data

    def fault(self):
        # Phase 1's barrier fenced the six relational sources. Only the lab produces QR.
        before = self.pg.state("ready")
        measured = self.kafka.state("measured")
        parts = measured["parts"]
        require(self.kafka.query_ids() == measured["queries"], "same seven baseline queries")
        require(
            kafka.ready(self.kafka.metadata(), parts, {1, 2, 3}, True) and self.store.drives(4), "all replicas healthy"
        )
        broker = kafka.verify_target(json.loads(docker("inspect", self.kafka.broker))[0], self.name)
        node = self.store.target(3)
        keys = self.kafka.keys(1025, 1000)
        targets = {topic: end + 1000 for topic, end in before["ends"].items()}
        data = dict(run=self.pg.run_id, phase="armed", baseline=measured["baseline"], ends=targets)
        if self.path.exists():
            raise ValueError("Already injected, do not replay")
        with ThreadPoolExecutor(max_workers=6) as pool:
            observers = {}

            def observe_kafka():
                pg.until(lambda: kafka.ready(self.kafka.metadata(), parts, {2, 3}), "leaders on two live brokers", 90)
                return time.time() - data["incident"]

            def observe_storage():
                pg.until(lambda: self.store.drives(3), "three storage nodes", 90)
                rates = self.store.s3("throughput", "degraded", "minio")
                return dict(elapsed=time.time() - data["incident"], **rates)

            def interrupt(primary, incident):
                data.update(incident=incident)
                atomic(self.path, data)
                docker("kill", primary, broker, node)
                require(
                    docker("inspect", "-f", "{{.State.Status}}", primary, broker, node).splitlines() == ["exited"] * 3,
                    "three simultaneous outages",
                )
                observers["kafka"] = pool.submit(observe_kafka)
                observers["store"] = pool.submit(observe_storage)

            try:
                self.pg.promote(interrupt)
                info = self.pg.state("promoted")
                pg.until(self.pg.slots, "three Debezium slots reconnected", 180)
                data.update(database=info["rto"], rpo=info["rpo"], cdc_ready=time.time() - info["incident"])
                data["election"] = observers["kafka"].result()
                # Bootstrap against both survivors even during DNS removal of the original broker.
                self.kafka.bootstrap = "kafka2:9092,kafka3:9092"
                require(self.kafka.offsets() == before["ends"], "no gap or unexpected replay at cutover")
                began = time.time()
                checkpoint = pool.submit(self.kafka.offsets, targets)
                qr = pool.submit(self.kafka.probe, "publish", ids=keys["qr.payment.events"], rate=40)
                updates = pool.submit(self.kafka.updates, keys, 1000)
                updates.result()
                qr.result()
                checkpoint.result()
                data.update(drained=time.time() - info["incident"], elapsed=time.time() - began, peak=self.kafka.peak)
                data["store"] = observers["store"].result()
                self.kafka.probe("audit", starts=before["ends"], expected=keys)
                require(self.kafka.query_ids() == measured["queries"], "no query restart during outage")
                require(
                    kafka.ready(self.kafka.metadata(), parts, {2, 3}) and self.store.drives(3),
                    "all probes served under reduced redundancy",
                )
                spark(self.kafka.worker, "scripts/kafka_bronze.py", json.dumps(targets), "1000")
                require(self.pg.sql(pg.COUNTS) == "1200000|600000|500000", "2.3M after promotion")
                data.update(phase="served", rto=time.time() - info["incident"])
                info.update(phase="drained", ends=targets)
                atomic(self.pg.path, info)
                print("Degraded service verified", data, flush=True)
            finally:
                if "incident" in data:
                    data["restart"] = time.time()
                    recover_nodes((broker, node))
                    atomic(self.path, data)

    def recover(self):
        data = self.state("served")
        parts = self.kafka.state("measured")["parts"]

        def storage_return():
            pg.until(lambda: self.store.drives(4), "four drives online")
            online = time.time() - data["restart"]
            digest = data["store"]["digest"]
            self.store.s3("check", digest)
            self.store.s3("check", digest, "store4")
            pg.until(self.store.shards, "healed probe shards", 180)
            return online, time.time() - data["restart"]

        def kafka_return():
            pg.until(lambda: kafka.ready(self.kafka.metadata(), parts, {1, 2, 3}), "full ISR", 180)
            elapsed = time.time() - data["restart"]
            self.kafka.preferred(parts)
            return elapsed

        with ThreadPoolExecutor(max_workers=3) as pool:
            s3 = pool.submit(storage_return)
            brokers = pool.submit(kafka_return)
            replica = pool.submit(self.pg.rejoin, publish=False)
            replica.result()
            data["standby"] = time.time() - data["restart"]
            data["rejoin"] = brokers.result()
            data["online"], data["heal"] = s3.result()
        self.kafka.bootstrap = kafka.BOOTSTRAP
        self.healthy(data)
        data.update(phase="recovered", redundancy=time.time() - data["incident"])
        atomic(self.path, data)
        print("Redundancy restored", data, flush=True)

    def healthy(self, data):
        require(self.pg.streaming("sync") and self.pg.slots(), "synchronous standby and three slots")
        require(self.store.drives(4) and self.store.shards(), "all nodes and probe shards")
        measured = self.kafka.state("measured")
        require(
            kafka.ready(self.kafka.metadata(), measured["parts"], {1, 2, 3}, True), "preferred leaders and full ISR"
        )
        require(
            self.kafka.offsets() == data["ends"] and self.kafka.query_ids() == measured["queries"],
            "no late replay or restart",
        )
        require(
            self.pg.sql(
                "select count(*) from ha_drill.marker where id in ('last_ack','after_promotion','rejoined')",
                self.pg.replica,
            )
            == "3",
            "three markers on replacement standby",
        )

    def validate(self):
        data = self.state("recovered")
        self.healthy(data)
        quality = validate_data(self.name, "2026-12-13", "2025-10-10", 2300000)
        audit = self.store.ice("audit")
        require(
            audit["tables"] == int(sql(self.name, "iceberg_catalog", "select count(*) from iceberg_tables"))
            and audit["files"] > 0,
            "current Iceberg references",
        )
        self.healthy(data)
        record("chaos", self.name, data["incident"], True, **quality, **audit, **summary(data))
        print(quality, audit, summary(data), flush=True)


def recover_nodes(nodes):
    stopped = [node for node in nodes if docker("inspect", "-f", "{{.State.Status}}", node) == "exited"]
    if stopped:
        docker("start", *stopped)


def summary(data):
    return dict(
        **{
            k: data[k]
            for k in (
                "rpo",
                "rto",
                "database",
                "election",
                "cdc_ready",
                "peak",
                "drained",
                "standby",
                "rejoin",
                "online",
                "heal",
                "redundancy",
            )
        },
        streams=7,
        events=7000,
        baseline=data["baseline"]["throughput"],
        throughput=7000 / data["elapsed"],
        storage_probe=data["store"]["elapsed"],
    )


def stop(lab):
    nodes = inventory(lab.name)
    for group in (
        ("cdc-runtime", "debezium"),
        ("spark-worker-1", "spark-master", "iceberg-rest"),
        kafka.NAMES,
        ("zookeeper", "seed", "minio"),
        storage.STORES,
        ("postgres",),
    ):
        ids = [nodes[n][0] for n in group if n in nodes and nodes[n][1] == "running"]
        if ids:
            docker("stop", "-t", "45", *ids)
    # The promoted primary and its replacement standby were launched outside Compose.
    for name in (lab.pg.primary, lab.pg.replica):
        if name in docker("ps", "--filter", "label=bankha=" + lab.pg.run_id, "--format", "{{.Names}}").splitlines():
            docker("stop", "-t", "45", name)


def main():
    phases = ("setup", "replicate", "streams", "baseline", "fault", "recover", "validate")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    parser.add_argument("action", choices=(*phases, "run", "stop"))
    args = parser.parse_args()
    lab = Drill(args.project)
    if args.action == "stop":
        stop(lab)
        return
    began = time.time()
    try:
        for phase in phases if args.action == "run" else (args.action,):
            print("Running", phase, flush=True)
            getattr(lab, phase)()
    except Exception:
        record("chaos", lab.name, began, False)
        raise


if __name__ == "__main__":
    main()
