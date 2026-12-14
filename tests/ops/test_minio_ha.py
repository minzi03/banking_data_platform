"""Isolation and integrity checks for the distributed storage lab."""

import json
from unittest.mock import Mock
from urllib.error import HTTPError

import pytest

from scripts import minio_ha as ha
from scripts import storage_probe
from scripts.cdc_exporter import recovery_metrics, storage_health


@pytest.mark.parametrize("name", ["docker", "banking", "bankdr01", "bankdrs3", "bankdrs3../", "bankdrs3-prod"])
def test_out_of_scope(monkeypatch, name):
    run = Mock()
    monkeypatch.setattr(ha, "docker", run)
    with pytest.raises(ValueError):
        ha.Storage(name)
    run.assert_not_called()


def test_independent_storage():
    cfg = {
        "services": {
            "minio": {"container_name": "bankdrs301-minio", "environment": {}, "volumes": [{"source": "minio-data"}]}
        },
        "volumes": {},
    }
    ha.configure(cfg)
    services = cfg["services"]
    assert services["seed"]["volumes"][0]["source"] == "minio-data"
    assert services["minio"]["volumes"][0]["read_only"]
    assert len({cfg["volumes"][n]["name"] for n in ha.STORES}) == 4
    for name in ha.STORES:
        assert services[name]["volumes"] == [dict(type="volume", source=name, target="/data")]
        assert services[name]["environment"]["MINIO_STORAGE_CLASS_STANDARD"] == "EC:2"
        assert "ports" not in services[name]


@pytest.mark.parametrize("fault", ["volume", "network", "restart", "name"])
def test_blast_radius(fault):
    name = "bankdrs301"
    node = dict(
        Id="test",
        Config=dict(Labels={"com.docker.compose.project": name, "com.docker.compose.service": "store4"}),
        NetworkSettings=dict(Networks={name + "_isolated": {}}),
        HostConfig=dict(RestartPolicy=dict(Name="no")),
        State=dict(Running=True),
        Mounts=[dict(Destination="/data", Name=name + "_store4")],
    )
    assert ha.verify_node(node, name, "store4") == "test"
    if fault == "volume":
        node["Mounts"][0]["Name"] = "docker_minio-data"
    elif fault == "network":
        node["NetworkSettings"]["Networks"]["other"] = {}
    elif fault == "restart":
        node["HostConfig"]["RestartPolicy"]["Name"] = "always"
    else:
        node["Config"]["Labels"]["com.docker.compose.service"] = "seed"
    with pytest.raises(ValueError):
        ha.verify_node(node, name, "store4")


@pytest.mark.parametrize("fault", ["missing", "corruption", "none"])
def test_verify_objects(monkeypatch, fault):
    monkeypatch.setattr(storage_probe, "client", lambda host="minio": host)
    monkeypatch.setattr(
        storage_probe, "objects", lambda host: {} if fault == "missing" and host == "minio" else {"a": 1}
    )
    monkeypatch.setattr(
        storage_probe, "read", lambda host, key: b"z" if host == "seed" and fault == "corruption" else b"x"
    )
    if fault == "none":
        assert storage_probe.verify()["objects"] == 1
    else:
        with pytest.raises(ValueError):
            storage_probe.verify()


def test_quorum_distinguishes_reads_from_writes(monkeypatch):
    def response(req, timeout):
        if req.full_url.endswith("/read"):
            from contextlib import nullcontext

            return nullcontext(Mock(status=200, headers={"X-Minio-Read-Quorum": "2"}))
        raise HTTPError(req.full_url, 503, "quorum", {"X-Minio-Write-Quorum": "3"}, None)

    monkeypatch.setattr("urllib.request.urlopen", response)
    metrics = storage_health()
    assert 'bank_minio_available{operation="read"} 1' in metrics
    assert 'bank_minio_available{operation="write"} 0' in metrics
    assert 'bank_minio_required_drives{operation="write"} 3' in metrics


def test_lab_metrics(tmp_path):
    (tmp_path / "bankdrs301-storage.json").write_text(
        json.dumps(dict(started=1, finished=20, objects=10, healthy_read=50, ok=1))
    )
    lines = recovery_metrics(tmp_path)
    assert 'bank_dr_objects_verified{scope="lab",action="storage"} 10.0' in lines
    assert 'bank_dr_healthy_read_mib_per_second{scope="lab",action="storage"} 50.0' in lines


def test_rejoining_node_reads_can_lag_admin_health(monkeypatch):
    import hashlib

    class NotVisible(Exception):
        pass

    client = Mock()
    client.exceptions.NoSuchKey = NotVisible
    client.list_objects_v2.return_value = {"KeyCount": 0}
    monkeypatch.setattr(storage_probe, "client", lambda host: client)
    monkeypatch.setattr(storage_probe.time, "sleep", lambda _: None)
    read = Mock(side_effect=[NotVisible(), *([b"valid"] * 16)])
    monkeypatch.setattr(storage_probe, "read", read)
    digest = hashlib.sha256(b"valid").hexdigest()
    assert storage_probe.check(digest, "store4") == {"verified": 16}
    assert read.call_count == 17
    read.side_effect = [NotVisible()]
    with pytest.raises(NotVisible):
        storage_probe.check(digest)
    read.side_effect = [b"invalid"]
    with pytest.raises(ValueError, match="mismatch"):
        storage_probe.check(digest, "store4")


def test_rejected_write_did_not_leave_an_object(monkeypatch):
    client = Mock()
    client.list_objects_v2.return_value = {"KeyCount": 1}
    monkeypatch.setattr(storage_probe, "client", lambda host: client)
    with pytest.raises(ValueError, match="partial"):
        storage_probe.check("unused")
