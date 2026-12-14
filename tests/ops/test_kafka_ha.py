"""Guards for the single-broker outage exercise."""

from unittest.mock import Mock

import pytest

from scripts import kafka_ha as ha
from scripts.cdc_exporter import partition_metrics
from scripts.kafka_bronze import check_window
from scripts.kafka_probe import verify_keys


@pytest.fixture
def metadata():
    return [
        dict(
            name=name,
            error_code=0,
            partitions=[dict(partition_index=0, error_code=0, replica_nodes=[1], isr_nodes=[1], leader_id=1)],
        )
        for name in [*ha.TOPICS, "__consumer_offsets", "connect-configs", "connect-status", "connect-offsets"]
    ]


def test_reassignment_and_isr(metadata):
    plan = ha.assignment(metadata)
    assert len(plan) == len(metadata)
    assert {p["replicas"][0] for p in plan[:7]} == {1, 2, 3}
    assert not ha.ready(metadata, plan, {1, 2, 3})
    for t in metadata:
        p = t["partitions"][0]
        replicas = next(item["replicas"] for item in plan if item["topic"] == t["name"])
        assert set(replicas) == {1, 2, 3}
        p.update(replica_nodes=replicas, isr_nodes=[2, 3], leader_id=2)
    assert ha.ready(metadata, plan, {2, 3})
    assert not ha.ready(metadata, plan, {1, 2, 3})
    assert "bank_kafka_under_replicated 11" in partition_metrics(metadata)
    metadata[0]["partitions"][0]["leader_id"] = -1
    assert not ha.ready(metadata, plan, {2, 3})
    assert "bank_kafka_offline_partitions 1" in partition_metrics(metadata)
    for t in metadata:
        p = t["partitions"][0]
        p.update(isr_nodes=[1, 2, 3], leader_id=p["replica_nodes"][0])
    assert ha.ready(metadata, plan, {1, 2, 3}, True)
    assert not ha.ready(metadata[:-1], plan, {1, 2, 3})


def test_missing_control_topic(metadata):
    with pytest.raises(ValueError):
        ha.assignment(metadata[:-1])


def test_error_is_not_healthy(metadata):
    metadata[0]["error_code"] = 5
    with pytest.raises(ValueError):
        partition_metrics(metadata)


def test_broker_isolation():
    name = "bankdrkafka01"
    cfg = {
        "services": {
            "kafka": {"container_name": name + "-kafka", "environment": {}, "volumes": [{"source": "kafka-data"}]},
            "debezium": {"environment": {}},
            "cdc-runtime": {"environment": {}},
        },
        "volumes": {},
    }
    ha.configure(cfg)
    brokers = [cfg["services"][n] for n in ha.NAMES]
    assert len({b["volumes"][0]["source"] for b in brokers}) == 3
    assert len({b["environment"]["KAFKA_BROKER_ID"] for b in brokers}) == 3
    for broker in brokers:
        assert broker["environment"]["KAFKA_MIN_INSYNC_REPLICAS"] == "2"
        assert broker["environment"]["KAFKA_DEFAULT_REPLICATION_FACTOR"] == "3"
        assert broker["environment"]["KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE"] == "false"
    assert cfg["services"]["debezium"]["environment"]["CONNECT_PRODUCER_ACKS"] == "all"
    assert cfg["services"]["cdc-runtime"]["environment"]["KAFKA_BOOTSTRAP_SERVERS"] == ha.BOOTSTRAP


@pytest.mark.parametrize("name", ["banking", "docker", "bankdr01", "bankdrkafka../", "bankdrkafka"])
def test_scope_before_docker(monkeypatch, name):
    run = Mock()
    monkeypatch.setattr(ha, "docker", run)
    with pytest.raises(ValueError):
        ha.Cluster(name)
    run.assert_not_called()


def test_target_fencing():
    name = "bankdrkafka01"
    node = dict(
        Id="abc",
        Config=dict(Labels={"com.docker.compose.project": name, "com.docker.compose.service": "kafka"}),
        NetworkSettings=dict(Networks={name + "_isolated": {}}),
        HostConfig=dict(RestartPolicy=dict(Name="no")),
        State=dict(Running=True),
        Mounts=[dict(Destination="/var/lib/kafka/data", Name=name + "_kafka-data")],
    )
    assert ha.verify_target(node, name) == "abc"
    node["Mounts"][0]["Name"] = "docker_kafka-data"
    with pytest.raises(ValueError):
        ha.verify_target(node, name)


@pytest.mark.parametrize("actual", [[4, 4, 6], [4, 6], [4, 5, 7], [4, 5, 6, 6]])
def test_duplicate_or_missing(actual):
    with pytest.raises(ValueError):
        check_window(actual, 7, 3)
    with pytest.raises(ValueError):
        verify_keys(actual, [4, 5, 6])


def test_unordered_exact_window():
    check_window([5, 4, 6], 7, 3)
    verify_keys([5, 4, 6], [4, 5, 6])
