"""
Tests for code_etl/shared/ops/iceberg_maintenance.py

Covers:
  - Table lists: FACT_TABLES, MART_TABLES, DIM_TABLES
  - run_maintenance: full mode, expire_only mode, error handling
  - parse_arguments: CLI arg parsing
"""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

# Import via importlib to avoid package conflicts.
# Stub CHỈ trong lúc exec rồi khôi phục — xem giải thích trong
# tests/ops/test_data_quality.py: stub không restore sẽ phá test chạy sau.
_STUBBED = {
    "pyspark": MagicMock(),
    "pyspark.sql": MagicMock(),
    "spark": MagicMock(),
    "spark.spark_session": MagicMock(),
}
_SAVED = {name: sys.modules.get(name) for name in _STUBBED}
sys.modules.update(_STUBBED)

_spec = importlib.util.spec_from_file_location(
    "iceberg_maintenance_mod", str(PROJECT_ROOT / "code_etl" / "shared" / "ops" / "iceberg_maintenance.py")
)
_imod = importlib.util.module_from_spec(_spec)
try:
    _spec.loader.exec_module(_imod)
finally:
    for _name, _previous in _SAVED.items():
        if _previous is None:
            sys.modules.pop(_name, None)
        else:
            sys.modules[_name] = _previous

FACT_TABLES = _imod.FACT_TABLES
MART_TABLES = _imod.MART_TABLES
DIM_TABLES = _imod.DIM_TABLES
run_maintenance = _imod.run_maintenance
parse_arguments = _imod.parse_arguments


class TestTableLists:
    """Tests for the maintenance table lists."""

    def test_fact_tables_are_iceberg_formatted(self):
        """All fact tables should use catalog.schema.table format."""
        for table in FACT_TABLES:
            assert table.startswith("lakehouse.")
            parts = table.split(".")
            assert len(parts) == 3, f"Invalid table name: {table}"

    def test_mart_tables_are_iceberg_formatted(self):
        """All mart tables should use catalog.schema.table format."""
        for table in MART_TABLES:
            assert table.startswith("lakehouse.")
            parts = table.split(".")
            assert len(parts) == 3

    def test_dim_tables_are_iceberg_formatted(self):
        """All dim tables should use catalog.schema.table format."""
        for table in DIM_TABLES:
            assert table.startswith("lakehouse.")
            parts = table.split(".")
            assert len(parts) == 3

    def test_fact_tables_not_empty(self):
        """Should have at least one fact table."""
        assert len(FACT_TABLES) > 0

    def test_mart_tables_not_empty(self):
        """Should have at least one mart table."""
        assert len(MART_TABLES) > 0

    def test_dim_tables_not_empty(self):
        """Should have at least one dim table."""
        assert len(DIM_TABLES) > 0

    def test_no_duplicates_across_groups(self):
        """Tables should not appear in multiple groups."""
        all_tables = FACT_TABLES + MART_TABLES + DIM_TABLES
        unique = set(all_tables)
        # Just verify we have the expected total count
        assert len(unique) == len(all_tables)


class TestRunMaintenance:
    """Tests for the run_maintenance function."""

    def test_full_mode_calls_all_three(self):
        """Full mode should call rewrite, expire, and orphan for each table."""
        spark = MagicMock()
        tables = ["lakehouse.bronze.core_account"]

        with (
            patch.object(_imod, "rewrite_data_files") as mock_rewrite,
            patch.object(_imod, "expire_snapshots") as mock_expire,
            patch.object(_imod, "remove_orphan_files") as mock_orphan,
        ):
            run_maintenance(spark, tables, mode="full")

            mock_rewrite.assert_called_once()
            mock_expire.assert_called_once()
            mock_orphan.assert_called_once()

    def test_expire_only_mode_calls_only_expire(self):
        """expire_only mode should only call expire_snapshots."""
        spark = MagicMock()
        tables = ["lakehouse.bronze.core_account"]

        with (
            patch.object(_imod, "rewrite_data_files") as mock_rewrite,
            patch.object(_imod, "expire_snapshots") as mock_expire,
            patch.object(_imod, "remove_orphan_files") as mock_orphan,
        ):
            run_maintenance(spark, tables, mode="expire_only")

            mock_rewrite.assert_not_called()
            mock_expire.assert_called_once()
            mock_orphan.assert_not_called()

    def test_continues_on_individual_failure(self):
        """Should continue processing other tables after one fails."""
        spark = MagicMock()
        tables = ["table1", "table2", "table3"]

        with (
            patch.object(_imod, "rewrite_data_files", side_effect=[Exception("fail"), None, None]),
            patch.object(_imod, "expire_snapshots"),
            patch.object(_imod, "remove_orphan_files"),
            pytest.raises(RuntimeError, match="Maintenance failed"),
        ):
            run_maintenance(spark, tables, mode="full")

    def test_empty_table_list(self):
        """Should handle empty table list without error."""
        spark = MagicMock()
        with (
            patch.object(_imod, "rewrite_data_files"),
            patch.object(_imod, "expire_snapshots"),
            patch.object(_imod, "remove_orphan_files"),
        ):
            run_maintenance(spark, [], mode="full")  # Should not raise


class TestParseArguments:
    """Tests for CLI argument parsing."""

    def test_default_args(self):
        """Should have default target=all and non-destructive mode=optimize."""
        with patch("sys.argv", ["iceberg_maintenance.py"]):
            args = parse_arguments()
            assert args.target == "all"
            assert args.mode == "optimize"

    def test_target_choices(self):
        """Should accept valid target choices."""
        for target in ["fact", "mart", "dim", "all"]:
            with patch("sys.argv", ["iceberg_maintenance.py", "--target", target]):
                args = parse_arguments()
                assert args.target == target

    def test_mode_choices(self):
        """Should accept valid mode choices."""
        for mode in ["full", "expire_only"]:
            with patch(
                "sys.argv", ["iceberg_maintenance.py", "--mode", mode, "--table", "lakehouse.silver.dim_branch"]
            ):
                args = parse_arguments()
                assert args.mode == mode


def test_partition_candidates_and_manifest_policy():
    rows = [
        {"table": "lakehouse.silver.fact_card_txn", "candidates": 0, "manifests": 6},
        {"table": "lakehouse.serving.aml_monitoring_current", "candidates": 3, "manifests": 1},
        {"table": "lakehouse.bronze.core_account_cdc_replay", "candidates": 3, "manifests": 10},
    ]
    spark = MagicMock()
    with patch.object(_imod, "rewrite_data_files") as data, patch.object(_imod, "rewrite_manifests") as manifests:
        _imod.optimize(spark, rows)
    data.assert_called_once_with(spark, rows[1]["table"])
    manifests.assert_called_once_with(spark, rows[0]["table"])


@pytest.mark.parametrize(
    "args",
    [
        ["--mode", "expire_only"],
        ["--mode", "full", "--table", "lakehouse.bronze.core_transaction_cdc"],
        ["--mode", "orphans", "--table", "lakehouse.serving.foo"],
        ["--delete-orphans"],
        ["--mode", "full", "--table", "lakehouse.silver.dim_product", "--delete-orphans"],
    ],
)
def test_cleanup_is_explicit(args):
    with patch("sys.argv", ["job", *args]), pytest.raises(SystemExit):
        parse_arguments()


def test_retention_and_catalog_scope():
    spark = MagicMock()
    t = "lakehouse.silver.dim_product"
    _imod.remove_orphan_files(spark, t)
    sql = spark.sql.call_args.args[0]
    assert "dry_run => true" in sql and "'silver.dim_product'" in sql and "+00:00" in sql
    with pytest.raises(ValueError):
        _imod.expire_snapshots(spark, t, retain_days=1)
    with pytest.raises(ValueError):
        _imod.remove_orphan_files(spark, t, older_than_days=1)
    with pytest.raises(ValueError):
        _imod.rewrite_manifests(spark, t + "';")


def test_benchmark_queries_and_units():
    from scripts.benchmark.trino_iceberg import planning_ms, workload

    assert planning_ms("Planning: 3.4ms, Execution: 3s") == 3.4
    assert planning_ms("Planning: 1.5s") == 1500
    assert len(workload("2026-12-11")) == 9
    assert "cob_dt = DATE '2026-12-11'" in workload("2026-12-11")["day"]
    with pytest.raises(ValueError):
        workload("bad date")


def test_inventory_exposition(tmp_path):
    import json
    from runpy import run_path

    metrics = run_path(str(PROJECT_ROOT / "docker/monitoring/exporters/freshness_exporter.py"))["inventory_metrics"]
    path = tmp_path / "inventory.json"
    assert metrics(path) == "iceberg_inventory_up 0\n"
    row = dict.fromkeys(
        [
            "data_files",
            "small_files",
            "candidates",
            "delete_files",
            "manifests",
            "snapshots",
            "bytes",
            "partitions",
            "max_files_per_partition",
            "max_partition_bytes",
        ],
        1,
    )
    row["table"] = "lakehouse.silver.fact_txn_account"
    path.write_text(json.dumps({"time": 12, "tables": [row]}))
    assert 'iceberg_small_files{layer="silver",table="fact_txn_account"} 1' in metrics(path)


def test_parallel_risk_layout_is_stable():
    spark = MagicMock()
    row = {"table": _imod.RISK_TABLE, "bytes": 77_000_000, "data_files": 1, "manifests": 2, "candidates": 0}
    with (
        patch.object(_imod, "rewrite_data_files") as compact,
        patch.object(_imod, "sort_for_trino") as sort,
        patch.object(_imod, "rewrite_manifests") as repack,
    ):
        _imod.optimize(spark, [dict(row, data_files=5, candidates=5)])
        sort.assert_not_called()
        _imod.optimize(spark, [row], risk_lookup=True)
        _imod.optimize(
            spark, [dict(row, bytes=280_126_200, data_files=22, candidates=22, manifests=1)], risk_lookup=True
        )
    sort.assert_called_once_with(spark, _imod.RISK_TABLE)
    repack.assert_called_once_with(spark, _imod.RISK_TABLE)
    compact.assert_not_called()


def test_time_travel_pair_rejects_result_drift():
    from scripts.benchmark.trino_iceberg import compare, pin_snapshot, workload

    sql = workload("2026-12-11")["day"]
    pinned = pin_snapshot(sql, {"lakehouse.silver.fact_txn_account": 123})
    assert "FROM silver.fact_txn_account FOR VERSION AS OF 123 WHERE cob_dt =" in pinned
    with pytest.raises(ValueError):
        pin_snapshot(sql, {"lakehouse.silver.fact_txn_account": None})
    row = {"name": "day", "iteration": 1, "rows": 15, "sha256": "a"}
    with pytest.raises(ValueError):
        compare([row], [dict(row, sha256="b")])


def test_online_sorted_once_and_other_small_tables_use_binpack():
    row = {
        "table": "lakehouse.bronze.online_transaction_cdc",
        "bytes": 150_000_000,
        "data_files": 102,
        "candidates": 102,
        "manifests": 3,
    }
    spark = MagicMock()
    with patch.object(_imod, "sort_for_trino") as sort, patch.object(_imod, "rewrite_data_files") as compact:
        _imod.optimize(spark, [row])
        _imod.optimize(spark, [dict(row, data_files=13, candidates=13)])
        sort.assert_called_once_with(spark, row["table"])
        compact.assert_not_called()
        _imod.optimize(spark, [dict(row, bytes=500_000)])
        compact.assert_called_once_with(spark, row["table"])
