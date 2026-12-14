"""Exercise both benchmark modes without touching a Docker daemon."""

import json
import runpy
import shlex
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from code_etl.shared.spark.batch_jobs import execute, validate_plan
from scripts.benchmark import etl_performance as perf
from scripts.benchmark import etl_stress as stress
from scripts.cdc_exporter import etl_metrics


@pytest.mark.parametrize(("layer", "sizes"), [("silver", [6, 6, 3, 3]), ("gold", [9, 9, 1])])
def test_plan_inventory(layer, sizes):
    groups = list(stress.batches(layer))
    assert list(map(len, groups)) == sizes
    plan = validate_plan(layer, sum(groups, []))
    assert all(path.is_file() for _, path in plan)
    if layer == "gold":
        assert plan[-1][1].stem == "campaign_target"
    else:
        assert all(module.startswith("scd") for module, _ in plan[:12])
        assert all(module == "fact_txn" for module, _ in plan[12:])


@pytest.mark.parametrize("items", [[], ["gold_job:test.yml"], ["fact_txn:../test.yml"], ["scd_type1:a.yml"] * 2])
def test_invalid_plan(items):
    with pytest.raises(ValueError):
        validate_plan("silver", items)


def test_batch_dispatch(monkeypatch):
    monkeypatch.setenv("BANK_ETL_BATCHED", "1")
    plugin = runpy.run_path(str(stress.ROOT / "airflow/plugins/spark_batches.py"))
    assert plugin["BATCHED"]
    cmd = plugin["command"](
        "silver", [("txn", "fact_txn.py", "facts/a.yml")], stress.DAY, "--backfill_from " + stress.FIRST
    )
    assert shlex.split(cmd)[-6:] == [
        "--jobs",
        "fact_txn:facts/a.yml",
        "--cob_dt",
        stress.DAY,
        "--backfill_from",
        stress.FIRST,
    ]


def test_stop_on_error_and_backfill_only_incremental():
    spark = MagicMock()
    spark.sparkContext.applicationId = "app"
    job = MagicMock(side_effect=[True, False])
    module = SimpleNamespace(__name__="fact_txn")
    plan = [
        (module, "job.yml", {"target": {"table": "txn"}, "job": {"incremental": flag}}) for flag in (False, True, True)
    ]
    with pytest.raises(RuntimeError, match="txn"):
        execute(spark, plan, stress.DAY, stress.FIRST, None, job)
    assert [c.kwargs["runner_kwargs"] for c in job.call_args_list] == [{}, {"backfill_from": stress.FIRST}]
    assert spark.sparkContext.setLocalProperty.call_count == 4


def test_metrics_suppress_previous_success(tmp_path):
    (tmp_path / "bankdrair01-etltuned.json").write_text('{"finished":1,"ok":1}')
    (tmp_path / "bankdrair02-etltuned.json").write_text('{"finished":2,"ok":0}')
    assert etl_metrics(tmp_path) == ['bank_etl_ok{mode="tuned"} 0.0', 'bank_etl_finished{mode="tuned"} 2.0']


def test_evidence_rejects_repeated_member(monkeypatch):
    jobs = [{"target": str(i), "application": str(i % 7)} for i in range(37)]
    monkeypatch.setattr(perf, "docker", lambda *args: json.dumps(jobs))
    assert perf.members("bankdrair71") == jobs
    jobs[-1] = jobs[0]
    with pytest.raises(ValueError, match="distinct"):
        perf.members("bankdrair71")


def test_stress_requires_copy(monkeypatch):
    monkeypatch.setattr(stress, "docker", lambda *args: "")
    with pytest.raises(ValueError, match="dedicated"):
        stress.guard("bankdrair73")
    with pytest.raises(ValueError, match="dedicated"):
        stress.guard("docker")


def test_reject_old_snapshot_with_correct_count(monkeypatch):
    rows = "fact_card_txn\told\t6042000\t435"
    monkeypatch.setattr(stress, "docker", lambda *args: rows)
    with pytest.raises(ValueError, match="application"):
        stress.snapshots("bankdrair73", [{"target": "fact_card_txn", "application": "new"}])
