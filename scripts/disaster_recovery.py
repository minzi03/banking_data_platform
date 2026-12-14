"""Offline, full-volume backup for the banking Docker stack. Restore to new volumes only."""

import argparse
import hashlib
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

if __package__:
    from .dr_stack import ROOT, project_name
else:
    from dr_stack import ROOT, project_name

VOLUMES = tuple(
    [
        "postgres-data",
        "minio-data",
        "kafka-data",
        "zookeeper-data",
        "zookeeper-log",
        "spark-data",
        "cdc-progress",
        "airflow-logs",
        "om-mysql-data",
        "om-es-data",
        "superset-home",
        "grafana-data",
        "prometheus-data",
        "iceberg-inventory",
        "sftp-upload",
        "alert-state",
    ]
)
HELPER = "python:3.12-slim"
METRICS = ROOT / "docker/.runtime/dr"
BASE = ("postgres", "minio", "zookeeper", "om-mysql", "om-elasticsearch")
MIDDLE = ("kafka", "iceberg-rest", "spark-master", "sftp")
WORKERS = ("spark-worker-1", "debezium", "trino", "prometheus", "alertmanager")
FINAL = ("airflow-scheduler", "cdc-runtime")


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, encoding="utf8").strip()


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(4 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def atomic(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix("." + uuid4().hex + ".tmp")
    temp.write_text(json.dumps(data, indent=2), encoding="utf8")
    temp.replace(path)


def inventory(project):
    raw = docker(
        "ps",
        "-a",
        "--filter",
        f"label=com.docker.compose.project={project}",
        "--format",
        '{{.ID}} {{.Label "com.docker.compose.service"}} {{.State}}',
    )
    result = {}
    for line in raw.splitlines():
        cid, name, state = line.split()
        if project == "docker":
            config = docker(
                "inspect", "--format", '{{index .Config.Labels "com.docker.compose.project.config_files"}}', cid
            )
            if not any(Path(p).name == "docker-compose.yml" for p in config.replace(chr(92), "/").split(",")):
                continue
        if name in result or state in ("restarting", "paused"):
            raise ValueError(f"Ambiguous or unstable service: {name}")
        result[name] = (cid, state)
    return result


def check_manifest(folder):
    manifest = folder / "manifest.json"
    if digest(manifest) != (folder / "manifest.sha256").read_text().strip():
        raise ValueError("Manifest checksum mismatch")
    data = json.loads(manifest.read_text())
    if data["version"] != 1 or set(data["archives"]) != set(VOLUMES):
        raise ValueError("Incomplete archive set")
    for name, entry in data["archives"].items():
        path = folder / (name + ".tar")
        if path.is_symlink() or path.stat().st_size != entry["bytes"] or digest(path) != entry["sha256"]:
            raise ValueError(f"Invalid archive: {name}")
    return data


def volume_names():
    return set(docker("volume", "ls", "-q").splitlines())


def require_cold(names):
    mounted = set(docker("ps", "--format", "{{.ID}}").splitlines())
    if mounted:
        paths = docker(
            "inspect", "--format", '{{range .Mounts}}{{if eq .Type "volume"}}{{println .Name}}{{end}}{{end}}', *mounted
        )
        if set(names).intersection(paths.splitlines()):
            raise RuntimeError("A source volume is mounted by a running container")


def start_groups(services):
    others = set(services).difference(BASE, MIDDLE, WORKERS, FINAL)
    failures = []
    for group in (BASE, MIDDLE, WORKERS, others, FINAL):
        active = [services[k] for k in group if k in services]
        if not active:
            continue
        try:
            docker("start", *active)
            wait_ready(active)
        except (RuntimeError, subprocess.CalledProcessError) as exc:
            failures.append(str(exc))
    if failures:
        raise RuntimeError("Check restart: " + " ".join(failures))


def wait_ready(ids, timeout=180):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        states = docker(
            "inspect", "-f", "{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}", *ids
        ).splitlines()
        if all(x.strip() in ("running healthy", "running") for x in states):
            return
        if any(x.startswith("exited") for x in states):
            break
        time.sleep(3)
    raise RuntimeError(f"Not ready: {ids} {states}")


def stop_groups(services):
    others = set(services).difference(BASE, MIDDLE, WORKERS, FINAL)
    for group in (FINAL, others, WORKERS, MIDDLE, BASE):
        active = [services[k] for k in group if k in services]
        if active:
            docker("stop", "-t", "15" if group is others else "75", *active)


def volume_archive(folder, name, volume, extract=False):
    # Stream binary tar via Docker. Do not expose the backup directory to a helper.
    path = folder / (name + ".tar")
    cmd = [
        "docker",
        "run",
        "--rm",
        "--network",
        "none",
        "-i",
        "-v",
        f"{volume}:/data" + ("" if extract else ":ro"),
        HELPER,
        "tar",
        "--numeric-owner",
        "--sparse",
        "-C",
        "/data",
    ]
    if extract:
        with path.open("rb") as stream:
            subprocess.run([*cmd, "-xpf", "-"], stdin=stream, check=True)
    else:
        with path.open("xb") as stream:
            subprocess.run([*cmd, "-cf", "-", "."], stdin=subprocess.DEVNULL, stdout=stream, check=True)


def backup(project, base, maintenance=False):
    if project != "docker":
        project_name(project)
    base = base.resolve()
    if base == ROOT or ROOT in base.parents:
        raise ValueError("Keep backup data outside the repository")
    services = inventory(project)
    required = {"postgres", "minio", "kafka", "sftp", "zookeeper"}
    if project == "docker":
        required.add("alertmanager")
    if not required <= services.keys():
        raise ValueError("Missing source containers")
    active = {name: cid for name, (cid, state) in services.items() if state == "running"}
    if active and not maintenance:
        raise RuntimeError("Stop writers first or schedule an explicit --maintenance window")
    if "airflow-scheduler" in active:
        check = docker(
            "exec",
            active["postgres"],
            "sh",
            "-ec",
            """psql -U "$POSTGRES_USER" -d "$AIRFLOW_DB" -Atc "SELECT count(*) FROM dag_run WHERE state IN ('queued','running')" """,
        )
        if check != "0":
            raise RuntimeError("Airflow has active runs; reschedule the backup")
    volumes = {v: project + "_" + v for v in VOLUMES}
    if project == "docker":
        volumes.pop("sftp-upload")
        volumes["alert-state"] = docker(
            "inspect",
            "-f",
            '{{range .Mounts}}{{if eq .Destination "/alertmanager"}}{{.Name}}{{end}}{{end}}',
            services["alertmanager"][0],
        )
    if not set(volumes.values()) <= volume_names():
        raise ValueError("Missing source volumes")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = base / (project + "-" + stamp + ".partial")
    out.mkdir(parents=True, mode=0o700)
    start = time.time()
    details = {"version": 1, "project": project, "started": start, "active": sorted(active), "archives": {}}
    try:
        stop_groups(active)
        require_cold(volumes.values())
        details["cold_at"] = time.time()
        for key in VOLUMES:
            print("Archive", key, flush=True)
            if key == "sftp-upload" and project == "docker":
                with (out / (key + ".tar")).open("wb") as stream:
                    subprocess.run(
                        ["docker", "cp", services["sftp"][0] + ":/home/sftp_user/upload/.", "-"],
                        stdout=stream,
                        check=True,
                    )
            else:
                volume_archive(out, key, volumes[key])
        require_cold(volumes.values())
    finally:
        start_groups(active)
    for key in VOLUMES:
        path = out / (key + ".tar")
        details["archives"][key] = {"bytes": path.stat().st_size, "sha256": digest(path)}
    details["completed"] = time.time()
    atomic(out / "manifest.json", details)
    (out / "manifest.sha256").write_text(digest(out / "manifest.json"))
    check_manifest(out)
    dest = out.with_suffix("")
    out.rename(dest)
    return dest, details


def restore(folder, project):
    project_name(project)
    folder = folder.resolve()
    if folder.suffix == ".partial":
        raise ValueError("Cannot restore an unfinished backup")
    if inventory(project) or any(v.startswith(project + "_") for v in volume_names()):
        raise ValueError("Target already exists. Use a fresh project")
    info = check_manifest(folder)
    run_id = uuid4().hex
    for key in VOLUMES:
        volume = project + "_" + key
        docker("volume", "create", "--label", "bankdr.restore=" + run_id, volume)
        if docker("volume", "inspect", "-f", '{{index .Labels "bankdr.restore"}}', volume) != run_id:
            raise RuntimeError("Unexpected existing volume")
        print("Restore", key, flush=True)
        volume_archive(folder, key, volume, True)
    return info


def record(action, project, started, ok, **extra):
    atomic(METRICS / f"{project}-{action}.json", dict(started=started, finished=time.time(), ok=int(ok), **extra))


def expire(base, project, keep):
    """Remove only known archive files in old, checksum-verified backup directories."""
    if keep < 2:
        raise ValueError("Retain at least two sets")
    base = base.resolve()
    pattern = re.compile(re.escape(project) + r"-[0-9]{8}T[0-9]{6}Z")
    folders = sorted(
        (
            p
            for p in base.iterdir()
            if pattern.fullmatch(p.name) and p.is_dir() and not p.is_symlink() and p.resolve().parent == base
        ),
        reverse=True,
    )
    if len(folders) <= keep:
        return
    expected = {k + ".tar" for k in VOLUMES} | {"manifest.json", "manifest.sha256"}
    for folder in folders:
        if {p.name for p in folder.iterdir()} != expected or check_manifest(folder)["project"] != project:
            raise ValueError("Refusing to expire unrecognized backup")
    for folder in folders[keep:]:
        for name in expected:
            (folder / name).unlink()
        folder.rmdir()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    save = commands.add_parser("backup")
    save.add_argument("project")
    save.add_argument("directory", type=Path)
    save.add_argument("--keep", type=int, help="Opt in to rotating verified sets, minimum 2")
    save.add_argument("--maintenance", action="store_true", help="Stop and resume the previously running services")
    commands.add_parser("verify").add_argument("directory", type=Path)
    load = commands.add_parser("restore")
    load.add_argument("directory", type=Path)
    load.add_argument("project", type=project_name)
    args = parser.parse_args()
    if args.action == "verify":
        if args.directory.resolve().suffix == ".partial":
            parser.error("Unfinished backup")
        check_manifest(args.directory)
        print("All checksums valid")
        return
    if args.project != "docker":
        project_name(args.project)
    start = time.time()
    try:
        if args.action == "backup":
            if args.keep is not None and args.keep < 2:
                parser.error("--keep requires at least two sets")
            path, data = backup(args.project, args.directory, args.maintenance)
            print("Verified backup:", path)
            if args.keep is not None:
                expire(args.directory, args.project, args.keep)
        else:
            data = restore(args.directory, args.project)
    except Exception:
        record(args.action, args.project, start, False)
        raise
    record(
        args.action,
        args.project,
        start,
        True,
        snapshot=data["cold_at"],
        size=sum(item["bytes"] for item in data["archives"].values()),
    )
    print("Elapsed seconds:", round(time.time() - start, 2))


if __name__ == "__main__":
    main()
