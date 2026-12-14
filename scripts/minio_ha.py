"""Isolated four-node MinIO drill on restored Docker volumes."""

import argparse
import copy
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor

from scripts.disaster_recovery import METRICS, atomic, docker, inventory, record, wait_ready
from scripts.dr_stack import ROOT, start
from scripts.dr_validate import require, spark, sql, validate_data
from scripts.kafka_ha import SevenStreams
from scripts.postgres_ha import COUNTS, until

NGINX = "nginx:1.28-alpine@sha256:a8b39bd9cf0f83869a2162827a0caf6137ddf759d50a171451b335cecc87d236"
STORES = ("store1", "store2", "store3", "store4")


def configure(cfg):
    services = cfg["services"]
    base = services.pop("minio")
    prefix = base["container_name"].removesuffix("-minio")
    for name in ("seed", *STORES):
        node = copy.deepcopy(base)
        node.update(hostname=name, container_name=prefix + "-" + name, networks={"isolated": {"aliases": [name]}})
        if name != "seed":
            cfg["volumes"][name] = {"name": prefix + "_" + name}
            node["volumes"] = [dict(type="volume", source=name, target="/data")]
            node["command"] = ["server", "http://store{1...4}:9000/data", "--console-address", ":9001"]
            node["environment"]["MINIO_STORAGE_CLASS_STANDARD"] = "EC:2"
            node["mem_limit"] = "768m"
        services[name] = node
    services["minio"] = dict(
        image=NGINX,
        container_name=prefix + "-minio",
        networks={"isolated": {"aliases": ["minio"]}},
        volumes=[
            dict(
                type="bind",
                source=str(ROOT / "docker/minio-ha.conf"),
                target="/etc/nginx/conf.d/default.conf",
                read_only=True,
            )
        ],
        healthcheck=dict(
            test=["CMD", "wget", "-q", "-O", "/dev/null", "http://127.0.0.1:9000/minio/health/cluster"],
            interval="5s",
            timeout="4s",
            retries=12,
        ),
    )


class Storage(SevenStreams):
    bootstrap = "kafka:9092"

    def __init__(self, name):
        if not re.fullmatch("bankdr(?:s3|chaos)[a-z0-9]{2,12}", name):
            raise ValueError("Use a new bankdrs3... restore")
        self.name = name
        self.worker = name + "-spark-worker-1"
        self.runtime = name + "-cdc-runtime"
        self.path = METRICS / (name + "-storage-state.json")
        labels = docker(
            "volume",
            "inspect",
            "-f",
            '{{index .Labels "bankdr.restore"}}',
            *[name + "_" + v for v in ("postgres-data", "kafka-data", "zookeeper-data", "minio-data", "cdc-progress")],
        ).splitlines()
        if len(set(labels)) != 1 or not re.fullmatch("[0-9a-f]{32}", labels[0]):
            raise ValueError("Volumes must belong to one restore")
        self.run_id = labels[0]

    def setup(self):
        if (
            inventory(self.name)
            or self.path.exists()
            or any(v.startswith(self.name + "_store") for v in docker("volume", "ls", "-q").splitlines())
        ):
            raise ValueError("Project already used")
        start(self.name, ["postgres", "zookeeper", "seed", *STORES], configure=configure)
        start(self.name, ["minio", "spark-master", "spark-worker-1", "kafka"], configure=configure)
        require(sql(self.name, "banking_db", COUNTS) == "1200000|600000|500000", "2.3M source transactions")
        atomic(self.path, dict(run=self.run_id, phase="setup"))

    def state(self, phase):
        info = json.loads(self.path.read_text())
        if info["run"] != self.run_id or info["phase"] != phase:
            raise ValueError("Wrong restore or phase")
        return info

    def s3(self, *args):
        return json.loads(docker(*self.worker_cmd("scripts/storage_probe.py", *args)).splitlines()[-1])

    def drives(self, online):
        info = json.loads(docker("exec", self.name + "-seed", "mc", "admin", "info", "--json", "target"))["info"]
        b = info["backend"]
        return (
            b["onlineDisks"] == online
            and b["offlineDisks"] == 4 - online
            and b["standardSCParity"] == 2
            and sum(s["state"] == "online" for s in info["servers"]) == online
        )

    def mirror(self):
        self.state("setup")
        docker(
            "exec",
            self.name + "-seed",
            "sh",
            "-ec",
            """mc alias set storage http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc alias set target http://store1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc mb --ignore-existing target/lakehouse
mc mirror --quiet --retry --max-workers 8 storage/lakehouse target/lakehouse >/dev/null""",
        )
        self.verified(self.s3("verify"))

    def verified(self, stats):
        state = self.state("setup")
        require(self.drives(4), "EC:2 on 4 drives")
        print(stats, flush=True)
        state.update(phase="verified", **stats)
        atomic(self.path, state)

    def streams(self):
        state = self.state("verified")
        for label, host in [("standalone", "seed"), ("healthy", "minio")]:
            state[label] = self.s3("throughput", label, host)
            print(label, state[label], flush=True)
        start(self.name, ["iceberg-rest", "debezium", "cdc-runtime"], configure=configure)
        until(
            lambda: sql(self.name, "banking_db", "select count(*) from pg_replication_slots where active") == "3",
            "3 CDC slots",
        )
        state.update(phase="running", ends=self.offsets(), ids=self.query_ids())
        atomic(self.path, state)

    def target(self, index):
        service = STORES[index]
        node = json.loads(docker("inspect", self.name + "-" + service))[0]
        return verify_node(node, self.name, service)

    def ice(self, mode, *args):
        spark(self.worker, "scripts/storage_iceberg.py", mode, *args)
        return json.loads(docker("exec", self.worker, "cat", "/tmp/storage-" + mode + ".json"))

    def prepare(self):
        state = self.state("running")
        state.update(phase="prepared", base=self.ice("prepare"))
        atomic(self.path, state)

    def fault(self):
        state = self.state("prepared")
        require(state["ends"] == self.offsets() and state["ids"] == self.query_ids(), "unchanged CDC")
        expected = self.keys(0, 1000)
        ends = {k: v + 1000 for k, v in state["ends"].items()}
        victim = self.target(3)
        require(self.drives(4), "healthy cluster")
        with ThreadPoolExecutor(max_workers=4) as pool:
            job = pool.submit(self.ice, "write")
            until(
                lambda: (
                    job.done()
                    or docker("exec", self.worker, "sh", "-c", "test ! -e /tmp/minio-spark-ready || echo ready")
                    == "ready"
                ),
                "Spark write window",
            )
            if job.done():
                job.result()
                raise RuntimeError("Missed Spark window")
            qr = pool.submit(self.probe, "publish", ids=expected["qr.payment.events"], rate=40)
            pg = pool.submit(self.updates, expected, 1000)
            time.sleep(2)
            if any(f.done() for f in (qr, pg, job)) or self.query_ids() != state["ids"]:
                raise RuntimeError("Workload inactive")
            incident = time.time()
            docker("kill", victim)
            try:
                until(lambda: self.drives(3), "one node offline", 45)
                state["degraded"] = self.s3("throughput", "degraded", "minio")
                print("Degraded", state["degraded"], flush=True)
                pg.result()
                qr.result()
                self.offsets(ends)
                state["drained"] = time.time() - incident
                state["write"] = job.result()
                self.probe("audit", starts=state["ends"], expected=expected)
                require(state["write"]["checksum"] == state["base"]["checksum"], "Spark scan checksum")
                require(self.query_ids() == state["ids"], "seven streams unchanged")
                spark(self.worker, "scripts/kafka_bronze.py", json.dumps(ends), "1000")
            finally:
                restart = time.time()
                docker("start", victim)
        until(lambda: self.drives(4), "all stores returned", 120)
        state.update(phase="rejoined", restart=restart, rejoin=time.time() - restart, incident=incident, ends=ends)
        atomic(self.path, state)
        print("Rejoined in", state["rejoin"], "seconds", flush=True)

    def shards(self):
        return (
            docker(
                "exec",
                self.name + "-store4",
                "sh",
                "-ec",
                """
            for i in $(seq 0 15); do
                base=/data/lakehouse/ha-drill/degraded/$i
                test -s "$base/xl.meta" && test -s "$base"/*/part.1 || exit 0
            done
            echo ready""",
            )
            == "ready"
        )

    def heal(self):
        state = self.state("rejoined")
        digest = state["degraded"]["digest"]
        self.s3("check", digest)
        self.s3("check", digest, "store4")
        until(self.shards, "16 recovered data shards on store4", 180)
        state.update(phase="healed", heal=time.time() - state["restart"])
        atomic(self.path, state)
        print("Verified healing", state["heal"], flush=True)

    def quorum(self):
        state = self.state("healed")
        require(self.drives(4) and self.offsets() == state["ends"], "healthy before quorum test")
        nodes = [self.target(i) for i in (1, 2)]
        docker("stop", "-t", "45", self.runtime)
        try:
            docker("kill", *nodes)
            until(
                lambda: (
                    docker(
                        "exec",
                        self.name + "-store1",
                        "sh",
                        "-ec",
                        'for path in cluster/read cluster; do curl -s -I -o /dev/null -w "%{http_code}" http://localhost:9000/minio/health/$path; done',
                    )
                    == "200503"
                ),
                "read available and write quorum lost",
                60,
            )
            until(lambda: self.drives(2), "two online drives reported by the admin API", 120)
            print(self.s3("no_quorum", state["degraded"]["digest"]), flush=True)
        finally:
            docker("start", *nodes)
            until(lambda: self.drives(4), "4 online after quorum test", 120)
            docker("start", self.runtime)
        wait_ready([self.runtime])
        require(
            self.query_ids() != state["ids"] and self.offsets() == state["ends"],
            "seven queries resumed from checkpoints",
        )
        self.s3("check", state["degraded"]["digest"])
        state.update(phase="quorum", quorum=1)
        atomic(self.path, state)

    def rollback(self):
        state = self.state("quorum")
        result = self.ice("rollback", str(state["base"]["snapshot"]))
        require(result["checksum"] == state["base"]["checksum"], "post-rollback scan checksum")
        state.update(phase="rollback", rollback=1)
        atomic(self.path, state)

    def validate(self):
        state = self.state("rollback")
        data = validate_data(self.name, "2026-12-13", "2025-10-10", 2300000)
        audit = self.ice("audit")
        require(
            audit["tables"] == int(sql(self.name, "iceberg_catalog", "select count(*) from iceberg_tables"))
            and audit["files"] > 0,
            "all active Iceberg tables",
        )
        require(
            self.offsets() == state["ends"] and len(self.query_ids()) == 7 and self.drives(4), "final lag and drives"
        )
        record(
            "storage",
            self.name,
            state["incident"],
            True,
            **data,
            **audit,
            **{k: state[k] for k in ("objects", "size", "rejoin", "heal", "quorum", "rollback", "drained")},
            **{k + "_" + op: state[k][op] for k in ("standalone", "healthy", "degraded") for op in ("read", "write")},
            healthy_query=state["base"]["latency"],
            degraded_query=state["write"]["latency"],
            streams=7,
        )
        print(data, audit, flush=True)


def verify_node(node, project, service):
    labels = node["Config"]["Labels"]
    if (
        not re.fullmatch("bankdr(?:s3|chaos)[a-z0-9]{2,12}", project)
        or service not in STORES
        or labels.get("com.docker.compose.project") != project
        or labels.get("com.docker.compose.service") != service
        or list(node["NetworkSettings"]["Networks"]) != [project + "_isolated"]
        or not node["State"]["Running"]
        or node["HostConfig"]["RestartPolicy"]["Name"] not in ("no", "")
        or [m.get("Name") for m in node["Mounts"] if m["Destination"] == "/data"] != [project + "_" + service]
    ):
        raise ValueError("Unexpected MinIO target")
    return node["Id"]


def main():
    steps = ("setup", "mirror", "streams", "prepare", "fault", "heal", "quorum", "rollback", "validate")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    parser.add_argument("action", choices=(*steps, "run", "stop"))
    args = parser.parse_args()
    lab = Storage(args.project)
    if args.action == "stop":
        services = inventory(lab.name)
        for group in (
            ("cdc-runtime", "debezium"),
            ("spark-worker-1", "spark-master", "iceberg-rest"),
            ("kafka", "minio", "seed"),
            STORES,
            ("zookeeper", "postgres"),
        ):
            active = [services[key][0] for key in group if key in services and services[key][1] == "running"]
            if active:
                docker("stop", "-t", "45", *active)
        return
    began = time.time()
    try:
        for action in steps if args.action == "run" else (args.action,):
            print("Running", action, flush=True)
            getattr(lab, action)()
    except Exception:
        record("storage", lab.name, began, False)
        raise


if __name__ == "__main__":
    main()
