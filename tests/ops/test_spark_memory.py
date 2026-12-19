"""Guard Spark memory profiles, sampling and the isolated benchmark dashboard."""

import json
import runpy
import shlex

import pytest

from scripts import airflow_ha as ha
from scripts.benchmark import spark_memory as memory
from scripts.benchmark.etl_performance import application_count
from scripts.cdc_exporter import memory_metrics

PLUGINS = ha.ROOT / "airflow/plugins"


@pytest.fixture
def profile(monkeypatch):
    monkeypatch.delenv("BANK_SPARK_GOLD_SUMMARIES", raising=False)
    monkeypatch.delenv("BANK_SPARK_GOLD_TUNED", raising=False)
    monkeypatch.delenv("BANK_SPARK_SERVING_TUNED", raising=False)
    for flag in ("BANK_SPARK_COMPACT", "BANK_ETL_BATCHED", "BANK_IO_BATCHED"):
        monkeypatch.setenv(flag, "1")
    return runpy.run_path(str(PLUGINS / "spark_resources.py"))["spark_task"]


def test_compact_requires_grouped_dags(profile, monkeypatch):
    monkeypatch.delenv("BANK_IO_BATCHED")
    with pytest.raises(ValueError, match="requires both"):
        profile("jdbc", "no")


def test_standard_commands_unmodified(monkeypatch):
    monkeypatch.delenv("BANK_SPARK_COMPACT", raising=False)
    task = runpy.run_path(str(PLUGINS / "spark_resources.py"))["spark_task"]
    assert task("silver", "standard") == {"bash_command": "standard"}


def test_jdbc_keeps_window_and_no_password_in_argv(profile):
    make = runpy.run_path(str(PLUGINS / "ingestion_batches.py"))["ingestion_command"]
    command = make(
        "card_crm",
        dict(db_user="reader", jdbc_url="jdbc:postgresql://postgres/db", db_password="private"),
        "{{ day }}",
        "{{ backfill }}",
    )
    options = profile("jdbc", command)
    assert options["pool_slots"] == 1 and options["pool"] == "bank_spark_batch"
    cmd = options["bash_command"]
    assert "private" not in cmd and "-e DB_PASSWORD" in cmd
    assert cmd.endswith("{{ backfill }}") and "--cob_dt {{ day }}" in cmd
    assert "spark.executor" not in cmd and "local[2]" in cmd


@pytest.mark.parametrize("layer", ["silver", "gold"])
def test_batch_uses_local_jvm_and_preserves_sql(profile, layer):
    make = runpy.run_path(str(PLUGINS / "spark_batches.py"))["command"]
    cmd = make(layer, [("target", "gold_job.py", "sample.yml")], "2026-12-13")
    opts = profile(layer, cmd)
    flags = shlex.split(opts["bash_command"])
    assert flags[flags.index("--driver-memory") + 1] == "1536m"
    assert "spark.sql.adaptive.skewJoin.enabled=true" in flags
    assert flags[-2:] == ["--cob_dt", "2026-12-13"]


def test_serving_reserves_both_slots(profile):
    command = runpy.run_path(str(PLUGINS / "ingestion_batches.py"))["LOCAL_SERVING"]
    opts = profile("serving", command + " /opt/project/code_etl/serving/sync_postgres.py --workers 2")
    assert opts["pool_slots"] == 2 and "2304m" in opts["bash_command"]
    with pytest.raises(ValueError):
        profile("serving", "echo unrelated")


def test_measurement_separates_cache_and_swap(tmp_path, monkeypatch):
    monkeypatch.setattr(memory, "CG", tmp_path)
    for name, value in {
        "memory.stat": "anon 40\ninactive_file 25",
        "memory.current": "70",
        "memory.swap.current": "2",
        "cpu.stat": "usage_usec 75",
    }.items():
        (tmp_path / name).write_text(value)
    row = memory.sample()
    assert (row["anon"], row["working"], row["swap"]) == (40, 45, 2)
    rows = [dict(row, at=i, cpu=i * 1000000) for i in range(30)]
    result = memory.summarize(rows, {"bronze": (2, 5), "silver": (6, 28)})
    assert result["bronze"]["cpu"] == 3 and result["silver"]["samples"] == 23
    with pytest.raises(ValueError):
        memory.summarize(rows[:2] + rows[26:], {"e2e": (0, 29)})


def test_failed_result_hides_last_good_peak(tmp_path):
    assert not memory_metrics(tmp_path)
    (tmp_path / "bankdrair01-memcompactdaily.json").write_text('{"finished":1,"ok":1}')
    (tmp_path / "bankdrair02-memcompactdaily.json").write_text('{"finished":2,"ok":0}')
    assert memory_metrics(tmp_path) == [
        'bank_spark_lab_ok{scale="daily",profile="compact"} 0.0',
        'bank_spark_lab_finished{scale="daily",profile="compact"} 2.0',
    ]


def test_dashboard_scopes():
    dashboard = json.loads(
        (ha.ROOT / "docker/monitoring/grafana/dashboards/spark-memory.json").read_text(encoding="utf8")
    )
    queries = [p["targets"][0]["expr"] for p in dashboard["panels"]]
    assert len(set(queries)) == len(queries)
    for scale in ("daily", "large"):
        for profile in ("baseline", "compact"):
            assert f'bank_spark_lab_peak_bytes{{scale="{scale}",profile="{profile}"}}' in queries


def test_local_id_collision_across_distinct_tasks():
    first = {"application": "local-1797685591508", "attempt": "core/attempt=1.log"}
    second = dict(first, attempt="card/attempt=1.log")
    assert application_count([first, first, second]) == 2
    assert application_count([dict(first, application="app-1"), dict(second, application="app-1")]) == 1
    with pytest.raises(ValueError, match="per attempt"):
        application_count([first, dict(first, application="local-123")])
    with pytest.raises(ValueError, match="task identity"):
        application_count([{"application": "local-123"}])


@pytest.mark.parametrize("job", ["serving/sync_postgres.py", "shared/ops/e2e_reconciliation.py"])
def test_tuned_serving_uses_exclusive_heap_and_bounded_shuffle(profile, monkeypatch, job):
    command = runpy.run_path(str(PLUGINS / "ingestion_batches.py"))["LOCAL_SERVING"]
    command += " --conf spark.sql.shuffle.partitions=32"
    command += " /opt/project/code_etl/" + job + " --cob_dt {{ day }}"
    gold = profile("gold", command)
    monkeypatch.setenv("BANK_SPARK_SERVING_TUNED", "1")
    opts = profile("serving", command)
    assert opts["pool_slots"] == 2
    flags = shlex.split(opts["bash_command"])
    assert flags[flags.index("--driver-memory") + 1] == "3328m"
    assert [v for v in flags if v.startswith("spark.sql.shuffle.partitions=")] == ["spark.sql.shuffle.partitions=96"]
    assert "spark.banking.mirrorPartitions=96" in flags
    assert "spark.sql.adaptive.advisoryPartitionSizeInBytes=16m" in flags
    assert opts["bash_command"].endswith("--cob_dt {{ day }}")
    assert profile("gold", command) == gold


def test_gold_tuning_does_not_change_other_layers(profile, monkeypatch):
    command = runpy.run_path(str(PLUGINS / "spark_batches.py"))["command"]
    cmd = command("gold", [("aml_monitoring", "gold_job.py", "risk/aml_monitoring.yml")], "{{ day }}")
    assert "goldClusteredWrite" not in profile("gold", cmd)["bash_command"]
    silver = profile("silver", cmd)
    monkeypatch.setenv("BANK_SPARK_GOLD_TUNED", "1")
    opts = profile("gold", cmd)
    args = shlex.split(opts["bash_command"])
    assert opts["pool_slots"] == 1
    assert "spark.banking.goldClusteredWrite=true" in args
    assert "spark.banking.goldSummaryCache=true" not in args
    monkeypatch.setenv("BANK_SPARK_GOLD_SUMMARIES", "1")
    assert "spark.banking.goldSummaryCache=true" in shlex.split(profile("gold", cmd)["bash_command"])
    assert [a for a in args if a.startswith("spark.sql.shuffle.partitions=")] == ["spark.sql.shuffle.partitions=64"]
    assert "1536m" in args and "local[2]" in args
    assert profile("silver", cmd) == silver


def test_layout_check_allows_file_changes_only():
    from scripts.benchmark.gold_layout import TABLES, compare

    sample = dict(rows=12, schema=[["id", "bigint"]], checksum="CAFE", files=1)
    before = dict.fromkeys(TABLES, sample)
    before["day"] = "2026-12-18"
    after = {**before, TABLES[0]: dict(sample, files=2)}
    compare(before, after)
    for key, value in (("rows", 11), ("schema", []), ("checksum", "CAFF")):
        with pytest.raises(ValueError, match=key):
            compare(before, {**after, TABLES[0]: {**sample, key: value}})


def test_summary_layout_compares_both_tables():
    from scripts.benchmark.gold_layout import SUMMARIES, TABLES, compare

    tables = TABLES + SUMMARIES
    sample = dict(rows=12, schema=[["id", "bigint"]], checksum="CAFE", files=1)
    before = dict.fromkeys(tables, sample)
    before["day"] = "2026-12-18"
    compare(before, before, tables)
    for table in SUMMARIES:
        changed = {**before, table: dict(sample, checksum="BEEF")}
        with pytest.raises(ValueError, match=table + " checksum"):
            compare(before, changed, tables)
