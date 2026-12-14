"""Recovery safety and monitoring regressions, without a Docker daemon."""

from unittest.mock import Mock

import pytest

from scripts import disaster_recovery as dr
from scripts import dr_stack
from scripts.cdc_exporter import recovery_metrics


@pytest.fixture
def archive(tmp_path):
    entries = {}
    for key in dr.VOLUMES:
        path = tmp_path / (key + ".tar")
        path.write_bytes(b"sample")
        entries[key] = {"bytes": 6, "sha256": dr.digest(path)}
    manifest = tmp_path / "manifest.json"
    dr.atomic(manifest, {"version": 1, "archives": entries})
    (tmp_path / "manifest.sha256").write_text(dr.digest(manifest))
    return tmp_path


@pytest.mark.parametrize("target", ["docker", "banking", "bankdr", "bankdr/x", "bankdr-1", "bankdrA1"])
def test_unsafe_restore_name(target):
    with pytest.raises(ValueError):
        dr_stack.project_name(target)


@pytest.mark.parametrize("failure", ["truncated", "corrupt", "manifest", "missing", "partial-set"])
def test_checksum_precedes_volume_creation(monkeypatch, archive, failure):
    assert len(dr.check_manifest(archive)["archives"]) == 16
    file = archive / "minio-data.tar"
    if failure == "manifest":
        (archive / "manifest.sha256").write_text("incorrect")
    elif failure == "missing":
        file.unlink()
    elif failure == "partial-set":
        data = dr.check_manifest(archive)
        data["archives"].pop("kafka-data")
        manifest = archive / "manifest.json"
        dr.atomic(manifest, data)
        (archive / "manifest.sha256").write_text(dr.digest(manifest))
    else:
        file.write_bytes(b"xxxxxx" if failure == "corrupt" else b"x")
    monkeypatch.setattr(dr, "inventory", lambda _: {})
    monkeypatch.setattr(dr, "volume_names", set)
    docker = Mock()
    monkeypatch.setattr(dr, "docker", docker)
    with pytest.raises((ValueError, FileNotFoundError)):
        dr.restore(archive, "bankdr01")
    docker.assert_not_called()


def test_refuse_existing_volume(monkeypatch, archive):
    monkeypatch.setattr(dr, "inventory", lambda _: {})
    monkeypatch.setattr(dr, "volume_names", lambda: {"bankdr01_postgres-data"})
    with pytest.raises(ValueError, match="already exists"):
        dr.restore(archive, "bankdr01")


def test_failure_restarts_only_previous_services(monkeypatch, tmp_path):
    project = "bankdrtest"
    prior = {k: (k, "exited") for k in ("postgres", "minio", "kafka", "sftp", "zookeeper")}
    prior["postgres"] = ("pg", "running")
    monkeypatch.setattr(dr, "inventory", lambda _: prior)
    monkeypatch.setattr(dr, "volume_names", lambda: {project + "_" + v for v in dr.VOLUMES})
    monkeypatch.setattr(dr, "require_cold", lambda _: None)
    stop, start = Mock(), Mock()
    monkeypatch.setattr(dr, "stop_groups", stop)
    monkeypatch.setattr(dr, "start_groups", start)
    monkeypatch.setattr(dr, "volume_archive", Mock(side_effect=OSError("full")))
    with pytest.raises(RuntimeError, match="maintenance"):
        dr.backup(project, tmp_path)
    stop.assert_not_called()
    with pytest.raises(OSError, match="full"):
        dr.backup(project, tmp_path, True)
    start.assert_called_once_with({"postgres": "pg"})
    assert not list(tmp_path.rglob("manifest.sha256"))


def test_latest_drill_cannot_hide_missing_main_backup(tmp_path):
    dr.atomic(tmp_path / "bankdr01-backup.json", dict(started=1, finished=2, ok=1, snapshot=1))
    dr.atomic(tmp_path / "bankdr02-backup.json", dict(started=3, finished=5, ok=0))
    lines = recovery_metrics(tmp_path)
    assert 'bank_dr_success{scope="lab",action="backup"} 0' in lines
    assert not any("main" in line or "snapshot" in line for line in lines)


def test_retention_only_rotates_complete_sets(archive, tmp_path):
    import shutil

    data = dr.check_manifest(archive)
    data["project"] = "bankdrtest"
    manifest = archive / "manifest.json"
    dr.atomic(manifest, data)
    (archive / "manifest.sha256").write_text(dr.digest(manifest))
    root = tmp_path / "rotation"
    root.mkdir()
    for d in ("01", "02", "03"):
        dest = root / f"bankdrtest-202612{d}T010000Z"
        dest.mkdir()
        for src in archive.iterdir():
            if src.is_file():
                shutil.copyfile(src, dest / src.name)
    (root / "bankdrtest-20261204T010000Z.partial").mkdir()
    dr.expire(root, "bankdrtest", 2)
    assert {p.name for p in root.iterdir()} == {
        "bankdrtest-20261202T010000Z",
        "bankdrtest-20261203T010000Z",
        "bankdrtest-20261204T010000Z.partial",
    }


def test_isolation(monkeypatch):
    import json

    raw = {
        "volumes": {"postgres-data": {}},
        "services": {
            name: {
                "ports": [8080],
                "healthcheck": {"test": ["CMD-SHELL", "echo $${HOSTNAME}"]},
                "volumes": [
                    {"type": "bind", "target": "/var/run/docker.sock"},
                    {"type": "bind", "target": "/opt/project"},
                ],
            }
            for name in dr_stack.CORE + dr_stack.EXTRA
        },
    }
    monkeypatch.setattr(dr_stack.subprocess, "check_output", lambda *a, **kw: json.dumps(raw))
    cfg = dr_stack.definition("bankdrtest")
    assert cfg["networks"]["isolated"]["internal"]
    assert cfg["services"]["airflow-scheduler"]["environment"]["AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE"] == "false"
    for service in cfg["services"].values():
        assert service["healthcheck"]["test"][1] == "echo ${HOSTNAME}"
        assert "ports" not in service and service["container_name"].startswith("bankdrtest-")
        for mount in service["volumes"]:
            assert mount["target"] != "/var/run/docker.sock"
            if mount["type"] == "bind":
                assert mount["read_only"]
    assert all(v["name"].startswith("bankdrtest_") for v in cfg["volumes"].values())
