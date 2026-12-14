"""Fail closed on unsafe PostgreSQL promotions and incomplete Spark checkpoints."""

import json
from unittest.mock import Mock

import pytest

from scripts import postgres_ha as ha
from scripts.cdc_exporter import recovery_metrics


@pytest.mark.parametrize("project", ["docker", "banking", "bankdr01", "bankdrha", "bankdrha01/..", "bankdrha-prod"])
def test_reject_non_lab_before_docker(monkeypatch, project):
    run = Mock()
    monkeypatch.setattr(ha, "docker", run)
    with pytest.raises(ValueError):
        ha.Lab(project)
    run.assert_not_called()


def test_unverified_restore(monkeypatch):
    monkeypatch.setattr(ha, "docker", Mock(return_value=""))
    with pytest.raises(ValueError, match="DR restore"):
        ha.Lab("bankdrha01")


@pytest.mark.parametrize("fault", ["lag", "missing", "uncommitted", "duplicate", "no_ingress"])
def test_committed_offsets(fault):
    topics = {"postgresql.banking." + key for key in ha.TABLES} | {"qr.payment.events"}
    before = dict.fromkeys(topics, 100)
    rows = {topic: dict(batch=2, end=101, lag=0) for topic in topics}
    assert ha.verify_offsets(rows, before) == dict.fromkeys(topics, 101)
    qr = rows["qr.payment.events"]
    if fault == "missing":
        del rows["qr.payment.events"]
    elif fault == "lag":
        qr["lag"] = 1
    elif fault == "uncommitted":
        qr["batch"] = None
    else:
        qr["end"] = 102 if fault == "duplicate" else 100
    with pytest.raises(ValueError):
        ha.verify_offsets(rows, before)


@pytest.mark.parametrize(
    "fault", ["unknown_volume", "restart", "async", "pending", "still_running", "missing_commit", "gap"]
)
def test_fault_cannot_promote(monkeypatch, tmp_path, fault):
    run = "f" * 32
    monkeypatch.setattr(ha, "METRICS", tmp_path)
    command = Mock(return_value=run)
    monkeypatch.setattr(ha, "docker", command)
    lab = ha.Lab("bankdrha01")
    lab.path.write_text(json.dumps(dict(phase="ready", run=run, epoch="6", ends={})))

    def node(name, volume):
        return dict(
            Id=name,
            Mounts=[dict(Destination=ha.DATA, Name=volume)],
            HostConfig=dict(RestartPolicy=dict(Name="always" if fault == "restart" else "no")),
            State=dict(Running=True),
            NetworkSettings=dict(Networks={lab.network: {}}),
            Config=dict(Labels=dict(bankha=run)),
        )

    primary = node("primary", "foreign" if fault == "unknown_volume" else lab.volume)
    standby = node("standby", lab.name + "_replica")
    command.side_effect = [
        json.dumps([primary, standby, node("connect", "")]),
        "",
        "running" if fault == "still_running" else "exited",
        "",
    ]
    monkeypatch.setattr(lab, "streaming", lambda _: fault != "async")
    monkeypatch.setattr(lab, "slots", lambda: True)
    monkeypatch.setattr(lab, "offsets", dict)
    queries = Mock(
        side_effect=[
            "on",
            "t",
            "7" if fault == "pending" else "6",
            "",
            "t",
            "0" if fault == "missing_commit" else "1",
            "7",
        ]
    )
    monkeypatch.setattr(lab, "sql", queries)
    with pytest.raises(ValueError):
        lab.failover()
    assert all("pg_promote" not in call.args[0] for call in queries.call_args_list)
    if fault in {"unknown_volume", "restart", "async", "pending"}:
        assert all(call.args[0] != "kill" for call in command.call_args_list)
    if fault == "still_running":
        assert all(call.args[0] != "rm" for call in command.call_args_list)


def test_lab_recovery_metrics(tmp_path):
    (tmp_path / "bankdrha01-failover.json").write_text(
        json.dumps(dict(started=1, finished=49, ok=1, rpo=0, rto=2, cdc_ready=16, drained=45, streams=7))
    )
    values = recovery_metrics(tmp_path)
    for key, value in [
        ("rpo_seconds", 0),
        ("rto_seconds", 2),
        ("cdc_ready_seconds", 16),
        ("drained_seconds", 45),
        ("streams", 7),
    ]:
        assert f'bank_dr_{key}{{scope="lab",action="failover"}} {value}.0' in values
