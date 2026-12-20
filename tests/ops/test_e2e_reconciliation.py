"""Reconciliation contracts, including executable Spark fault fixtures."""

import importlib.util
import json
import re
import runpy
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
MODULE = ROOT / "code_etl/shared/ops/e2e_reconciliation.py"


@pytest.fixture
def controls():
    spec = importlib.util.spec_from_file_location("controls", MODULE)
    mod = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"pyspark": MagicMock(), "pyspark.sql": MagicMock()}):
        spec.loader.exec_module(mod)
    return mod


def test_config_matches_dbt_and_sync(controls):
    config = yaml.safe_load(controls.CONFIG.read_text(encoding="utf8"))
    assert len(config["transactions"]) == 3
    assert len(config["history"]) == 6
    assert len(config["current"]) == 2
    tasks = list(controls.checks(None, config, "2025-10-10", "2026-12-18", "2026-12-11"))
    assert len(tasks) == 43
    assert tasks[0][3].args[1]["source"] == "core_banking.txn_account"
    assert tasks[7][3].args[-2:] == ("2026-12-12", "2026-12-18")
    slices = {}
    for stage, name, _, _ in tasks:
        if stage == "serving":
            sql = (ROOT / f"dbt/models/serving/{name}.sql").read_text(encoding="utf8")
            match = re.search(r"source\('gold', '([a-z_0-9]+)'\)", sql)
            if match:
                slices[name] = match[1]
    assert config["gold_slices"] == slices
    assert len(slices) == 18


def test_missing_results_cannot_pass(controls, tmp_path):
    with pytest.raises(ValueError):
        controls.run([], "2026-12-18", tmp_path / "report.json")
    with pytest.raises(ValueError):
        controls.failures({})
    assert controls.failures({"keys": 0}) == ["keys"]
    assert not controls.failures({"keys": 1, "rows_pg": 1, "totals": [["VND", "C", 1, "1.00"]]})
    assert controls.failures({"keys": 2, "rows_pg": 2, "duplicate_pg": 1, "missing_pg": 1}) == [
        "duplicate_pg",
        "missing_pg",
    ]


def test_report_fails_closed_and_metrics_do_not_leak_values(controls, tmp_path):
    path = tmp_path / "reconciliation.json"
    emit = runpy.run_path(str(ROOT / "docker/monitoring/exporters/freshness_exporter.py"))["reconciliation_metrics"]
    assert emit(path) == "bank_reconciliation_report_up 0\n"
    tasks = [
        ("money", "account", "2026-12-11", lambda: {"keys": 1, "totals": [["VND", "C", 1, "9876543.00"]]}),
        ("money", "account", "2026-12-18", lambda: {"keys": 3, "silver_difference": 1}),
        ("gold", "kpi", "2026-12-18", MagicMock(side_effect=RuntimeError("private details"))),
    ]
    assert controls.run(tasks, "2026-12-18", path) == 1
    assert "private details" not in path.read_text()
    assert json.loads(path.read_text())["failed"] == 2
    metrics = emit(path)
    assert 'bank_reconciliation_snapshot_reused{stage="money",dataset="account"} 0' in metrics
    assert "9876543.00" not in metrics
    assert 'bank_reconciliation_keys{stage="money",dataset="account"} 4' in metrics
    assert 'bank_reconciliation_failures{stage="money",dataset="account"} 1' in metrics
    assert controls.run(tasks[:1], "2026-12-11", path) == 0
    assert "bank_reconciliation_failed_checks 0" in emit(path)


def test_sync_has_reconciliation_gate():
    text = (ROOT / "airflow/dags/ops/ops_serving_sync_dag.py").read_text(encoding="utf8")
    assert "sync_serving >> wait_cdc >> reconcile_published >> end" in text
    assert 'upstream_success_sql("cdc_consolidation_pipeline", COB_DT)' in text
    assert "reconcile_published] >> audit_failed" in text


@pytest.mark.parametrize(
    "previous,force,expected",
    [("same", False, [1, 8]), ("old", False, None), (None, False, None), ("same", True, None)],
)
def test_journal_scope(controls, monkeypatch, previous, force, expected):
    monkeypatch.setenv("POSTGRES_USER", "test")
    monkeypatch.setenv("POSTGRES_PASSWORD", "test")
    spark = MagicMock()
    conn = spark.sparkContext._jvm.java.sql.DriverManager.getConnection.return_value
    stmt = conn.createStatement.return_value
    stmt.executeUpdate.return_value = 1
    monkeypatch.setattr(controls, "read_journal", lambda *_: (42, previous, [1, 8], "schema"))
    monkeypatch.setattr(controls, "snapshot_proof", lambda *_: "same")
    compare = MagicMock(return_value={"keys": 2})
    monkeypatch.setattr(controls, "mirror", compare)
    args = (spark, {"name": "aml_monitoring_current"}, "2026-12-18", "aml_monitoring", force)
    assert controls.journaled_mirror(*args) == {"keys": 2}
    assert compare.call_args.args[-1] == expected
    assert "revision = 42" in stmt.executeUpdate.call_args.args[0]
    stmt.executeUpdate.reset_mock()
    compare.return_value = {"keys": 2, "payload": 1}
    assert controls.journaled_mirror(*args)["payload"] == 1
    stmt.executeUpdate.assert_not_called()
    compare.return_value = {"keys": 2}
    stmt.executeUpdate.return_value = 0
    with pytest.raises(RuntimeError, match="PostgreSQL changed"):
        controls.journaled_mirror(*args)
    stmt.executeUpdate.reset_mock()
    monkeypatch.setattr(controls, "snapshot_proof", MagicMock(side_effect=["same", "new"]))
    with pytest.raises(RuntimeError, match="Iceberg changed"):
        controls.journaled_mirror(*args)
    stmt.executeUpdate.assert_not_called()
    assert conn.close.call_count == 4


def test_incremental_never_skips_unverified_empty_results(controls):
    assert controls.failures({"keys": 0, "verified_snapshot": 1}) == []
    assert controls.failures({"keys": 0, "verified_snapshot": 1, "missing_postgres": 1}) == ["missing_postgres"]
    assert controls.failures({"keys": 0}) == ["keys"]
    cfg = yaml.safe_load(controls.CONFIG.read_text())
    tasks = list(controls.checks(None, cfg, "2026-12-18", "2026-12-18", incremental=True))
    assert {name for _, name, _, task in tasks if task.func == controls.journaled_mirror} == {
        "fraud_risk_txn_current",
        "aml_monitoring_current",
    }
    assert len(tasks) == 36


@pytest.mark.integration
def test_spark_detects_compensating_amounts_missing_keys_and_overlap():
    session = pytest.importorskip("pyspark.sql").SparkSession
    from code_etl.shared.ops.e2e_reconciliation import compare, failures, history

    spark = session.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").getOrCreate()
    try:
        source = spark.sql("SELECT * FROM VALUES (1,10,'A'),(2,20,'B') t(id,amount,kind)")

        def detect(df):
            return set(failures(compare({"source": source, "target": df}, ["id"], ["kind"], "amount")))

        assert not detect(source)
        assert detect(spark.sql("SELECT * FROM VALUES (1,11,'A'),(2,19,'B') t(id,amount,kind)")) == {"amount_errors"}
        assert detect(source.where("id=1").union(source.where("id=1"))) == {"duplicate_target", "missing_target"}
        mixed = spark.sql("SELECT id, amount, cast(id AS BIGINT) kind FROM values (1, 10) t(id,amount)")
        assert not failures(
            compare({"a": mixed, "b": mixed.selectExpr("id", "cast(kind AS INT) kind")}, ["id"], ["kind"])
        )
        left = spark.sql("SELECT 1 id, cast(NULL AS STRING) a, 'x' b")
        right = spark.sql("SELECT 1 id, 'x' a, cast(NULL AS STRING) b")
        assert failures(compare({"a": left, "b": right}, ["id"], ["a", "b"])) == ["payload"]
        dated = spark.sql("SELECT 1 id, date '2026-12-17' cob_dt")
        assert failures(compare({"a": dated, "b": dated}, ["id"], ["cob_dt"], expected_day="2026-12-18")) == [
            "wrong_day"
        ]
        # A missing key and a duplicate can cancel in totals. Check both paths
        # against the same three-way input, including a payload and date fault.
        clean = spark.sql("SELECT 1 id, date '2026-12-18' cob_dt UNION ALL SELECT 2, date '2026-12-18'")
        sides = {"iceberg": clean, "gold": clean, "postgres": clean.where("id = 1").union(dated)}
        expected = compare(sides, ["id"], ["cob_dt"], expected_day="2026-12-18")
        assert set(failures(expected)) == {"missing_postgres", "duplicate_postgres", "payload", "wrong_day"}
        assert compare(sides, ["id"], ["cob_dt"], expected_day="2026-12-18", partitions=3) == expected
        # Compare the optimized mirror to the unpartitioned reference, including
        # a null composite key, payload null positions and uneven duplicate counts.
        sample = spark.sql("""SELECT * FROM VALUES (1,1,8,NULL),(2,NULL,NULL,8),(3,2,4,2)
                              t(id,part,x,y)""")
        changed = spark.sql("""SELECT * FROM VALUES (1,1,NULL,8),(2,NULL,NULL,8),(2,NULL,NULL,8)
                               t(id,part,x,y)""")
        mirrors = {"postgres": changed, "gold": sample, "iceberg": sample}
        baseline = compare(mirrors, ["id", "part"], ["x", "y"])
        assert set(failures(baseline)) == {"nulls", "missing_postgres", "duplicate_postgres", "payload"}
        assert compare(mirrors, ["id", "part"], ["x", "y"], partitions=3) == baseline
        # A real amount or FK diagnostic must retain the full path.
        for extra, field, error in (
            ("NULL AS _value", "_value", "nulls"),
            ("11 AS _value", "_value", "amount_errors"),
            ("true AS _orphan", None, "orphans"),
        ):
            a = spark.sql("SELECT 1 AS id, 'A' AS kind, 10 AS _value")
            b = spark.sql("SELECT 1 AS id, 'A' AS kind, " + extra)
            pair = {"a": a, "b": b}
            expected_result = compare(pair, ["id"], ["kind"], field)
            assert failures(expected_result) == [error]
            assert compare(pair, ["id"], ["kind"], field, partitions=3) == expected_result
        with pytest.raises(ValueError, match="positive"):
            compare(sides, ["id"], ["cob_dt"], partitions=0)
        hist = spark.sql("""SELECT * FROM VALUES
            (1,date '2026-01-01',date '2026-01-31',0),
            (1,date '2026-01-10',date '2026-01-11',0),
            (1,date '2026-01-31',date '9999-12-31',1)
            t(id,effective_from,effective_to,is_current)""")
        assert history(hist, "id")["overlap"] == 2
    finally:
        spark.stop()


@pytest.mark.parametrize(
    "start,end", [("2026-12-18", "2026-12-18"), ("2024-02-29", "2024-03-01"), ("2025-12-31", "2026-01-01")]
)
def test_source_window_uses_utc_midnights_for_ict_days(controls, start, end):
    assert controls.source_window("txn_date", start, end) == (
        f"txn_date >= date '{start}' - interval '7 hours' and txn_date < (date '{end}' + 1) - interval '7 hours'"
    )


def test_source_window_rejects_invalid_inputs(controls):
    day = "2026-12-18"
    with pytest.raises(ValueError, match="identifier"):
        controls.source_window("txn_date::date", day, day)
    with pytest.raises(ValueError, match="start"):
        controls.source_window("txn_date", "2026-12-19", day)
    with pytest.raises(ValueError):
        controls.source_window("txn_date", day, "2026-02-29")


@pytest.mark.parametrize("name", ["account", "card", "online"])
def test_postgres_controls_use_identical_time_range(controls, name, monkeypatch):
    cfg = yaml.safe_load(controls.CONFIG.read_text(encoding="utf8"))["transactions"][name]
    start, end = "2025-10-10", "2026-12-18"
    window = controls.source_window(cfg["event"], start, end)
    jdbc = MagicMock(side_effect=RuntimeError("stop at JDBC"))
    monkeypatch.setattr(controls, "jdbc", jdbc)
    for fn in (controls.transactions, controls.money_buckets):
        with pytest.raises(RuntimeError, match="stop at JDBC"):
            fn(None, cfg, start, end)
        query = jdbc.call_args.args[1]
        assert "where " + window in query
    assert f"({cfg['event']} + interval '7 hours')::date as cob_dt" in jdbc.call_args_list[0].args[1]
