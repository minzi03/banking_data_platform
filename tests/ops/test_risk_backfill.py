"""Physical Parquet checks on complete Gold backfills."""

from unittest.mock import MagicMock

import pytest

from scripts.benchmark import risk_backfill as risk


@pytest.mark.parametrize("small,groups", [(False, 1), (True, 3)])
def test_physical_layout(small, groups):
    files = [(6000000, groups, 123), (6084000, groups, 456)]
    assert risk.verify_files(files, small) == dict(files=files, bytes=579, groups=2 * groups)
    for invalid in (files[:1], files * 2, [files[0], (6083999, groups, 456)], [files[0], (6084000, groups, 0)]):
        with pytest.raises(ValueError):
            risk.verify_files(invalid, small)
    with pytest.raises(ValueError):
        risk.verify_files(files, not small)


def test_prepare_only_touches_risk_tables():
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = [(risk.PROPERTY, str(16 * risk.MIB))]
    assert risk.inspect_tables(spark, "prepare") == {}
    assert [call.args[0] for call in spark.sql.call_args_list if call.args[0].startswith("ALTER")] == [
        f"ALTER TABLE lakehouse.gold.{name} SET TBLPROPERTIES ('{risk.PROPERTY}'='16777216')"
        for name in ("aml_monitoring", "fraud_risk_txn")
    ]


def test_ignored_setting_fails():
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = []
    with pytest.raises(ValueError, match="setting"):
        risk.inspect_tables(spark, "prepare")


def test_baseline_is_read_only():
    spark = MagicMock()
    spark.sql.return_value.collect.side_effect = [[], [(6000000, 1, 123), (6084000, 1, 456)]] * 2
    report = risk.inspect_tables(spark, "baseline")
    assert set(report) == set(risk.TABLES)
    assert all(call.args[0].startswith(("SHOW", "SELECT")) for call in spark.sql.call_args_list)


@pytest.mark.parametrize("args", [["gold"], ["gold", "--large", "--prepared"], ["serving", "--large"], ["sample"]])
def test_small_groups_require_fresh_gold_clone(args, monkeypatch):
    from scripts.benchmark import spark_memory

    monkeypatch.setattr("sys.argv", ["spark_memory", *args, "--small-risk-groups"])
    with pytest.raises(SystemExit) as caught:
        spark_memory.main()
    assert caught.value.code == 2


def test_refuse_mismatched_mount(monkeypatch):
    from scripts import airflow_ha as ha

    monkeypatch.setattr(ha, "target", MagicMock())
    docker = MagicMock(side_effect=["bankdrair792", '[{"Name":"unrelated"}]'])
    monkeypatch.setattr(ha, "docker", docker)
    with pytest.raises(ValueError, match="mounted"):
        risk.run("bankdrair792", "prepare")
    assert docker.call_count == 2


def test_write_timing_rejects_missing_duplicate_or_reversed_markers():
    start = "[2026-12-20T03:48:53.622+0700] INFO Đang ghi vào lakehouse.gold.aml_monitoring bằng overwritePartitions"
    end = f"[2026-12-20T03:49:23.093+0700] INFO GOLD_CLUSTERED target=lakehouse.gold.aml_monitoring ranges=2 cob_dt={risk.DAY}"
    assert risk.write_seconds([start, end], "aml_monitoring") == 29.471
    for lines in ([start], [start, start, end], [start, end.replace("03:49", "03:47")]):
        with pytest.raises(ValueError):
            risk.write_seconds(lines, "aml_monitoring")
