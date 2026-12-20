"""Safety and completeness checks for the isolated IO benchmark."""

import json
import runpy
from datetime import date, timedelta
from unittest.mock import MagicMock

import pytest

from code_etl.bronze.base_job.jdbc_batch import prepare
from governance.freshness_checks import FreshnessChecker
from scripts import airflow_dispatch
from scripts.benchmark import io_performance as io
from scripts.benchmark.replay_contracts import reference
from scripts.cdc_exporter import io_metrics


def test_grouped_command_preserves_connection(monkeypatch):
    monkeypatch.setenv("BANK_IO_BATCHED", "1")
    mod = runpy.run_path(str(io.ha.ROOT / "airflow/plugins/ingestion_batches.py"))
    jdbc = {"db_user": "test", "jdbc_url": "jdbc:postgresql://postgres/db", "db_password": "never-on-argv"}
    cmd = mod["ingestion_command"]("core_banking", jdbc, io.ha.DAY, "--backfill_from 2025-10-10")
    assert mod["IO_BATCHED"] and "exec -e DB_PASSWORD " in cmd
    assert jdbc["db_password"] not in cmd and "--backfill_from 2025-10-10" in cmd
    with pytest.raises(ValueError):
        mod["ingestion_command"]("../docs", jdbc, io.ha.DAY, "")


@pytest.mark.parametrize("strategy", ["initial_full", "full_snapshot"])
def test_only_incremental_receives_window(strategy):
    config = {"load": {"strategy": strategy}, "source": {}}
    assert prepare(config, io.ha.DAY, "2025-10-10") is None
    assert config["source"] == {}


def test_bounded_backfill():
    config = {"load": {"strategy": "incremental"}, "source": {"fetchsize": 50000}}
    assert prepare(config, "2026-12-18", None) is None
    assert config["source"] == {"fetchsize": 10000}
    with pytest.raises(ValueError):
        prepare(config, "2026-12-18", "2026-12-19")
    assert prepare(config, "2026-12-18", "2025-10-10") == "2025-10-10"
    assert config["source"]["jdbc_partition"] == dict(
        partition_column="cob_dt", lower_bound="2025-10-10", upper_bound="2026-12-19", num_partitions=2
    )
    config["source"]["jdbc_partition"] = {"num_partitions": 3}
    prepare(config, "2026-12-18", "2025-10-10")
    assert config["source"]["jdbc_partition"] == {"num_partitions": 3}


def test_clone_blocks_live_source(monkeypatch):
    monkeypatch.setattr(io.ha, "inventory", lambda p: {})
    monkeypatch.setattr(io, "volume_names", lambda: {"bankstress_postgres-data"})

    def docker(*args):
        assert args[0] == "ps"
        return "running"

    monkeypatch.setattr(io, "docker", docker)
    with pytest.raises(ValueError, match="offline"):
        io.clone("bankdrairtest")
    with pytest.raises(ValueError, match="dedicated"):
        io.clone("docker")


def test_duplicate_target_rejected(monkeypatch):
    jobs = [{"target": str(i), "application": str(i % 3)} for i in range(23)]
    monkeypatch.setattr(io, "docker", lambda *a: json.dumps(jobs))
    assert io.jdbc_members("bankdrairtest") == jobs
    jobs[1] = jobs[0]
    with pytest.raises(ValueError, match="23 JDBC"):
        io.jdbc_members("bankdrairtest")


def test_fault_marker_is_one_shot(monkeypatch, tmp_path):
    path = tmp_path / "fail-jdbc_batch"
    path.touch()
    monkeypatch.setattr(airflow_dispatch, "Path", lambda value: tmp_path / value.split("/")[-1])
    assert airflow_dispatch.failure_point(["/sync_postgres.py"]) is None
    assert airflow_dispatch.failure_point(["/jdbc_batch.py"]) == b"JDBC_JOB {"
    assert airflow_dispatch.failure_point(["/jdbc_batch.py"]) is None


def test_historical_clock_still_detects_stale_data(monkeypatch):
    from governance import freshness_checks

    monkeypatch.setattr(freshness_checks, "F", MagicMock())
    spark = MagicMock()
    frame = spark.table.return_value
    frame.columns = ["cob_dt"]
    day = date(2026, 12, 13)
    frame.select.return_value.collect.return_value = [{"last_updated": day}]
    check = FreshnessChecker().check_freshness
    assert check(spark, "table", 24, "cob_dt", reference_time=reference(day)).age_hours == 9
    assert check(spark, "table", 24, "cob_dt", reference_time=reference(day) + timedelta(days=1)).status == "FAIL"


def test_failed_trial_suppresses_stale_success(tmp_path):
    (tmp_path / "bankdrair01-iotuned.json").write_text('{"finished":1,"ok":1}')
    (tmp_path / "bankdrair02-iotuned.json").write_text('{"finished":2,"ok":0}')
    assert io_metrics(tmp_path) == ['bank_io_ok{mode="tuned"} 0.0', 'bank_io_finished{mode="tuned"} 2.0']


def test_recovery_uses_fault_timestamp_even_without_task_fail_row():
    line = "[2026-12-19T17:01:40.440+0700] {subprocess.py:93} INFO - IO_FAULT after JDBC_JOB {"
    assert io.recovery_seconds(line, "2|1797674593.082664") == 92.643
    with pytest.raises(ValueError, match="successful retry"):
        io.recovery_seconds(line, "1|1797674593")
    with pytest.raises(ValueError, match="before injection"):
        io.recovery_seconds(line, "2|0")


def test_reconciliation_timings_are_separate_and_complete(monkeypatch):
    day = "2026-12-18"
    rows = [
        dict(stage="serving", name=str(i), scope=day, errors=[], seconds=i, counts={"private": 1}) for i in range(36)
    ]

    def read(*args):
        return json.dumps(dict(day=day, failed=0, checks=rows, seconds=120 if args[-1].startswith("/var/run") else 330))

    monkeypatch.setattr(io, "docker", read)
    reports = io.reconciliation_times("bankdrair7122", day)
    assert reports["dag"]["seconds"] == 120
    assert reports["history"]["seconds"] == 330
    assert reports["dag"]["controls"]["serving.3"] == 3
    assert "private" not in json.dumps(reports)
    for bad in ({"scope": "2026-12-17"}, {"errors": ["fault"]}, {"name": "1"}):
        rows[0] = dict(rows[0], scope=day, errors=[], name="0")
        rows[0].update(bad)
        with pytest.raises(ValueError, match="timing scope"):
            io.reconciliation_times("bankdrair7122", day)
