"""Isolation, dispatch and evidence checks for the Airflow HA exercise."""

import json

import pytest

from scripts import airflow_dispatch as dispatch
from scripts import airflow_ha as ha
from scripts.cdc_exporter import airflow_ha_metrics

LAB = "bankdrair01"


def node(service="worker1"):
    return {
        "Name": "/" + LAB + "-" + service,
        "Config": {"Labels": {"com.docker.compose.project": LAB, "com.docker.compose.service": service}},
        "NetworkSettings": {"Networks": {LAB + "_isolated": {}}},
        "Mounts": [],
        "State": {"Running": True},
    }


@pytest.mark.parametrize("bad", ["docker", "bankdrha01", "bankdrair", "bankdrair01/..", "bankdrair;other"])
def test_reject_foreign_project(bad):
    with pytest.raises(ValueError):
        ha.project(bad)


@pytest.mark.parametrize("case", ["project", "service", "network", "socket", "name", "stopped"])
def test_mutation_guard(case):
    target = node()
    ha.verify_target(LAB, "worker1", target)
    if case == "project":
        target["Config"]["Labels"]["com.docker.compose.project"] = "docker"
    elif case == "service":
        target["Config"]["Labels"]["com.docker.compose.service"] = "postgres"
    elif case == "network":
        target["NetworkSettings"]["Networks"]["external"] = {}
    elif case == "socket":
        target["Mounts"].append({"Destination": "/var/run/docker.sock"})
    elif case == "name":
        target["Name"] = "/banking-postgres"
    else:
        target["State"]["Running"] = False
    with pytest.raises(ValueError):
        ha.verify_target(LAB, "worker1", target)


def test_layout():
    services = {}
    for service in ("airflow-webserver", "airflow-scheduler", "postgres", "spark-worker-1", "dbt"):
        services[service] = dict(
            container_name=LAB + "-" + service,
            volumes=[dict(target="/usr/src/dbt")],
            environment=dict(AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://postgres/airflow"),
            healthcheck={},
        )
    cfg = dict(services=services, volumes={})
    ha.configure(cfg)
    for name in ha.APPS:
        app = services[name]
        assert app["hostname"] == name
        assert list(app["networks"]) == ["isolated"]
        assert app["environment"]["AIRFLOW__CORE__EXECUTOR"] == "CeleryExecutor"
        assert app["environment"]["AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE"] == "false"
        assert all(m["target"] != "/var/run/docker.sock" for m in app["volumes"])
        assert any(m["target"] == "/dispatch" for m in app["volumes"]) == name.startswith("worker")
        assert not app.get("ports")


def test_dispatch(monkeypatch):
    monkeypatch.setenv("DB_PASSWORD", "sentinel")
    name, args, env = dispatch.parse(
        ["exec", "-e", "DB_PASSWORD", dispatch.SPARK, "/opt/spark/bin/spark-submit", "job.py"]
    )
    assert dispatch.command(name, args) == args
    assert env == {"DB_PASSWORD": "sentinel"} and "sentinel" not in args
    assert "spark.cores.max=2" in args
    assert dispatch.command(dispatch.DBT, ["sh", "-lc", "cd /usr/src/dbt && dbt deps"]) == ["dbt", "deps"]
    with pytest.raises(ValueError):
        dispatch.endpoint("banking-postgres")
    with pytest.raises(ValueError):
        dispatch.command(dispatch.SPARK, ["other"])
    with pytest.raises(ValueError):
        dispatch.parse(["exec", "-e", "OTHER", dispatch.SPARK, "job"])


def test_restore_after_failure(monkeypatch):
    calls = []
    monkeypatch.setattr(ha, "target", lambda *a: "isolated")

    def docker(*args):
        calls.append(args)
        return "exited"

    monkeypatch.setattr(ha, "docker", docker)
    monkeypatch.setattr(ha, "wait_ready", lambda ids: None)

    def failed():
        raise TimeoutError

    with pytest.raises(TimeoutError):
        ha.interrupt(LAB, "web1", failed)
    assert calls[-1] == ("start", "isolated")


def test_resume_never_retriggers_existing_dags(monkeypatch):
    calls = []
    responses = iter(["first", "first|success\nsecond|success"])
    monkeypatch.setattr(ha, "metadata", lambda *args: next(responses))
    monkeypatch.setattr(ha, "trigger", lambda p, dags, run: calls.append(dags))
    ha.stage(LAB, ["first", "second"], "ha_base")
    assert calls == [["second"]]


def test_latest_failure_hides_stale_metrics(tmp_path):
    assert not airflow_ha_metrics(tmp_path)
    for n in (1, 2):
        (tmp_path / f"bankdrair0{n}-airflowha.json").write_text(json.dumps(dict(ok=int(n == 1), finished=n, tasks=99)))
    assert airflow_ha_metrics(tmp_path) == ["bank_airflow_ha_ok 0.0", "bank_airflow_ha_finished 2.0"]
