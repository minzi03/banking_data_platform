"""The restartable main driver must resume all seven existing streams or fail closed."""

from pathlib import Path

import pytest
import yaml

from scripts import cdc_runtime as runtime

ROOT = Path(__file__).resolve().parents[2]


def test_runtime_command(tmp_path, monkeypatch):
    monkeypatch.chdir(ROOT)
    status = tmp_path / "status.json"
    status.write_text("stale")
    monkeypatch.setattr(runtime, "STATUS", status)
    monkeypatch.setattr(runtime.sys, "argv", ["cdc_runtime.py"])
    calls = []
    monkeypatch.setattr(runtime.os, "execv", lambda binary, args: calls.append(args))
    runtime.main()
    assert not status.exists()
    (command,) = calls
    assert "--require-checkpoint" in command
    assert "--starting_offsets" not in command
    configs = [command[i + 1] for i, arg in enumerate(command) if arg == "--config"]
    assert len(configs) == 7
    assert sorted(configs) == sorted(map(str, runtime.CONFIGS))


def test_runtime_health():
    names = runtime.expected_queries(runtime.CONFIGS)
    queries = [{"name": name, "active": True, "run_id": str(i)} for i, name in enumerate(names)]
    status = {"time": 100, "queries": queries}
    assert runtime.healthy(status, names, 110)
    assert not runtime.healthy(status, names, 161)
    assert not runtime.healthy(status, names, 99)
    for field, value in [("active", False), ("run_id", ""), ("name", queries[1]["name"])]:
        bad = [dict(queries[0], **{field: value}), *queries[1:]]
        assert not runtime.healthy(dict(status, queries=bad), names, 110)
    with pytest.raises(ValueError):
        runtime.expected_queries(runtime.CONFIGS[:-1])


def test_runtime_storage_and_restart():
    base = yaml.safe_load((ROOT / "docker/docker-compose.yml").read_text(encoding="utf8"))
    overlay = yaml.safe_load((ROOT / "docker/docker-compose.cdc-runtime.yml").read_text(encoding="utf8"))
    service = overlay["services"]["cdc-runtime"]
    assert service["restart"] == "unless-stopped"
    assert "cdc-progress:/var/run/cdc-progress" in service["volumes"]
    for name in ("kafka", "zookeeper"):
        for mount in base["services"][name]["volumes"]:
            volume = mount.split(":")[0]
            assert volume in base["volumes"] and "merchant" not in volume
