"""Safety gates and evidence for the combined failover drill."""

import json
from unittest.mock import Mock

import pytest

from scripts import chaos_drill as chaos
from scripts.cdc_exporter import recovery_metrics


@pytest.mark.parametrize(
    "name", ["docker", "banking", "bankdrha01", "bankdrs301", "bankdrkafka01", "bankdrchaos", "bankdrchaos../"]
)
def test_reject_unrelated_stack(monkeypatch, name):
    init = Mock()
    monkeypatch.setattr(chaos.pg, "Lab", init)
    with pytest.raises(ValueError):
        chaos.Drill(name)
    init.assert_not_called()


def test_combined_network_and_volumes():
    name = "bankdrchaos01"
    cfg = dict(
        services={
            "minio": dict(container_name=name + "-minio", environment={}, volumes=[dict(source="minio-data")]),
            "kafka": dict(container_name=name + "-kafka", environment={}, volumes=[dict(source="kafka-data")]),
            "debezium": dict(environment={}),
            "cdc-runtime": dict(environment={}),
        },
        volumes={},
    )
    chaos.configure(cfg)
    services = cfg["services"]
    assert services["seed"]["volumes"][0]["source"] == "minio-data"
    assert services["debezium"]["environment"]["BOOTSTRAP_SERVERS"] == chaos.kafka.BOOTSTRAP
    assert services["cdc-runtime"]["environment"]["KAFKA_BOOTSTRAP_SERVERS"] == chaos.kafka.BOOTSTRAP
    mounted = set()
    for service in (*chaos.kafka.NAMES, *chaos.storage.STORES):
        node = services[service]
        assert list(node["networks"]) == ["isolated"]
        assert not node.get("ports")
        mounted.add(node["volumes"][0]["source"])
    assert len(mounted) == 7
    assert "minio-data" not in mounted


def test_recovery_only_restarts_exited_targets(monkeypatch):
    command = Mock(side_effect=["running", "exited", ""])
    monkeypatch.setattr(chaos, "docker", command)
    chaos.recover_nodes(["broker", "store"])
    command.assert_called_with("start", "store")


@pytest.mark.parametrize("phase,run", [("armed", "current"), ("served", "old")])
def test_incomplete_chaos_cannot_be_declared_recovered(tmp_path, phase, run):
    drill = object.__new__(chaos.Drill)
    drill.pg = Mock(run_id="current")
    drill.path = tmp_path / "state.json"
    drill.path.write_text(json.dumps(dict(phase=phase, run=run)))
    with pytest.raises(ValueError):
        drill.recover()
    drill.pg.rejoin.assert_not_called()


def test_recovery_metrics_keep_the_two_clocks_separate(tmp_path):
    state = dict(
        rpo=0,
        rto=120,
        database=3,
        election=20,
        cdc_ready=45,
        peak=3500,
        drained=96,
        standby=31,
        rejoin=20,
        online=2,
        heal=25,
        redundancy=157,
        baseline={"throughput": 110},
        elapsed=70,
        store={"elapsed": 19},
    )
    summary = chaos.summary(state)
    assert summary["throughput"] == 100
    (tmp_path / "bankdrchaos01-chaos.json").write_text(json.dumps(dict(started=1, finished=400, ok=1, **summary)))
    lines = recovery_metrics(tmp_path)
    for key, value in [("database", 3), ("rto", 120), ("redundancy", 157), ("storage_probe", 19), ("standby", 31)]:
        assert f'bank_dr_{key}_seconds{{scope="lab",action="chaos"}} {value}.0' in lines


def test_mixed_restore_rejected(monkeypatch):
    monkeypatch.setattr(chaos.pg, "Lab", lambda _: Mock(run_id="a"))
    monkeypatch.setattr(chaos.kafka, "Cluster", lambda _: Mock(run_id="b"))
    monkeypatch.setattr(chaos.storage, "Storage", lambda _: Mock(run_id="b"))
    with pytest.raises(ValueError, match="Mixed"):
        chaos.Drill("bankdrchaos01")
