"""Start a recovery drill without published ports, Docker socket or production volumes."""

import argparse
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CORE = ("postgres", "minio", "zookeeper", "kafka", "iceberg-rest", "spark-master", "spark-worker-1", "sftp")
EXTRA = (
    "debezium",
    "cdc-runtime",
    "trino",
    "superset",
    "airflow-webserver",
    "airflow-scheduler",
    "grafana",
    "prometheus",
    "alertmanager",
    "cdc-exporter",
    "freshness-exporter",
    "om-mysql",
    "om-elasticsearch",
    "openmetadata",
    "mlflow",
    "dbt",
    "kafka-ui",
    "api",
    "streamlit",
)


def project_name(name):
    if not re.fullmatch(r"bankdr[a-z0-9]{2,24}", name):
        raise ValueError("Use an isolated bankdr... project name")
    return name


def definition(project):
    project_name(project)
    cmd = [
        "docker",
        "compose",
        "--env-file",
        "docker/.env",
        "-p",
        "docker",
        "-f",
        "docker/docker-compose.yml",
        "-f",
        "docker/docker-compose.cdc-runtime.yml",
        "--profile",
        "all",
        "config",
        "--format",
        "json",
    ]
    cfg = json.loads(subprocess.check_output(cmd, cwd=ROOT))
    services = {}
    for name in CORE + EXTRA:
        service = cfg["services"][name]
        for field in ("build", "profiles", "ports", "restart", "depends_on", "env_file"):
            service.pop(field, None)
        # Compose config preserves escaped dollars in shell probes. Normalize
        # before escaping the entire in-memory document for a second parse.
        if "healthcheck" in service:
            probe = service["healthcheck"]
            probe["test"] = [part.replace("$$", "$") for part in probe["test"]]
        service.setdefault("image", "docker-" + name)
        service["container_name"] = project + "-" + name
        service["networks"] = {"isolated": {"aliases": [name]}}
        mounts = [m for m in service.get("volumes", []) if m["target"] != "/var/run/docker.sock"]
        for mount in mounts:
            if mount["type"] == "bind":
                mount["read_only"] = True
        if name == "airflow-scheduler":
            service.setdefault("environment", {})["AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE"] = "false"
        if name == "sftp":
            mounts.append(dict(type="volume", source="sftp-upload", target="/home/sftp_user/upload"))
        if name == "alertmanager":
            mounts.append(dict(type="volume", source="alert-state", target="/alertmanager"))
        service["volumes"] = mounts
        services[name] = service
    volumes = {
        key: {"external": True, "name": project + "_" + key} for key in [*cfg["volumes"], "sftp-upload", "alert-state"]
    }
    return {"services": services, "volumes": volumes, "networks": {"isolated": {"internal": True}}}


def start(project, names, *, configure=None):
    cfg = definition(project)
    if configure:
        configure(cfg)
    if any(name not in cfg["services"] for name in names):
        raise ValueError("Unknown drill service")
    if "airflow-scheduler" in names:
        # Manual or pending runs could still execute with use_job_schedule disabled.
        if __package__:
            from .dr_validate import sql
        else:
            from dr_validate import sql
        if sql(project, "airflow", "SELECT count(*) FROM dag_run WHERE state IN ('queued','running');") != "0":
            raise ValueError("Drain existing DAG runs before the scheduler drill")
    # The rendered config includes local connection settings. Keep it in memory.
    command = [
        "docker",
        "compose",
        "--env-file",
        "docker/.env",
        "-p",
        project,
        "-f",
        "-",
        "up",
        "-d",
        "--no-deps",
        "--no-build",
        "--pull",
        "never",
    ]
    payload = json.dumps(cfg).replace("$", "$$").encode()
    if __package__:
        from .disaster_recovery import BASE, MIDDLE, WORKERS, wait_ready
    else:
        from disaster_recovery import BASE, MIDDLE, WORKERS, wait_ready
    for group in (BASE, MIDDLE, WORKERS, sorted(set(names).difference(BASE, MIDDLE, WORKERS))):
        selected = [name for name in group if name in names]
        if selected:
            subprocess.run(command + selected, input=payload, cwd=ROOT, check=True)
            wait_ready([project + "-" + name for name in selected])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=project_name)
    parser.add_argument("services", nargs="*")
    args = parser.parse_args()
    start(args.project, args.services or CORE)
