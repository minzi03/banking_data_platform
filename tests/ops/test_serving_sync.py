"""Regression coverage for snapshot-driven PostgreSQL serving."""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

# Stub CHỈ trong lúc exec rồi khôi phục — cùng khuôn tests/ops/test_iceberg_maintenance.py.
_STUBBED = {
    "pyspark": MagicMock(),
    "pyspark.sql": MagicMock(),
    "spark": MagicMock(),
    "spark.spark_session": MagicMock(),
}
_SAVED = {name: sys.modules.get(name) for name in _STUBBED}
sys.modules.update(_STUBBED)

_spec = importlib.util.spec_from_file_location(
    "sync_postgres_mod",
    str(PROJECT_ROOT / "code_etl" / "serving" / "sync_postgres.py"),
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

_pg_type = _imod._pg_type
load_config = _imod.load_config
parse_args = _imod.parse_args
CONFIG_FILE = _imod.CONFIG_FILE


class FakeSparkType:
    def __init__(self, name):
        self.__class__.__name__ = name

    def __repr__(self):  # pragma: no cover - debug helper
        return f"FakeSparkType({type(self).__name__})"


def _fake_type(class_name, precision=None, scale=None):
    """Tạo đối tượng giả có __class__.__name__ đúng như Spark DataType."""
    cls = type(class_name, (), {})
    obj = cls()
    if precision is not None:
        obj.precision = precision
        obj.scale = scale
    return obj


class TestPgTypeMapping:
    def test_simple_types(self):
        assert _pg_type(_fake_type("StringType")) == "TEXT"
        assert _pg_type(_fake_type("LongType")) == "BIGINT"
        assert _pg_type(_fake_type("IntegerType")) == "INTEGER"
        assert _pg_type(_fake_type("DoubleType")) == "DOUBLE PRECISION"
        assert _pg_type(_fake_type("DateType")) == "DATE"
        assert _pg_type(_fake_type("TimestampType")) == "TIMESTAMP"
        assert _pg_type(_fake_type("BooleanType")) == "BOOLEAN"

    def test_timestamp_ntz_maps(self):
        """
        Trino trả `timestamp` (không zone) về Spark dưới dạng TimestampNTZType.
        Thiếu map này thì bảng serving có cột timestamp do dbt sinh (vd
        merchant_payment_notification_current) fail lúc sync — đã gặp thật.
        """
        assert _pg_type(_fake_type("TimestampNTZType")) == "TIMESTAMP"

    def test_decimal_keeps_precision_scale(self):
        assert _pg_type(_fake_type("DecimalType", precision=18, scale=2)) == "NUMERIC(18,2)"

    def test_unsupported_type_raises(self):
        with pytest.raises(TypeError, match="ArrayType"):
            _pg_type(_fake_type("ArrayType"))


class TestConfig:
    def test_config_loads(self):
        config = load_config(CONFIG_FILE)
        assert config["target_schema"] == "serving"
        assert len(config["tables"]) > 0

    def test_each_table_has_name_and_key(self):
        config = load_config(CONFIG_FILE)
        for t in config["tables"]:
            assert "name" in t and "key" in t, t
            assert isinstance(t["key"], list) and t["key"], t

    def test_customer_grain_tables_use_customer_id_key(self):
        config = load_config(CONFIG_FILE)
        by_name = {t["name"]: t for t in config["tables"]}
        assert by_name["mart_customer_360_current"]["key"] == ["customer_id"]
        assert by_name["loan_portfolio_risk_current"]["key"] == ["branch_code", "product_code"]
        assert by_name["fraud_risk_txn_current"]["key"] == ["txn_id"]


class TestParseArgs:
    def test_only_defaults_empty(self):
        with patch("sys.argv", ["sync_postgres.py", "--cob_dt", "2025-12-31"]):
            args = parse_args()
            assert args.only == ""
            assert args.cob_dt == "2025-12-31"

    def test_cob_dt_required(self):
        with patch("sys.argv", ["sync_postgres.py"]), pytest.raises(SystemExit):
            parse_args()


def _frame():
    df = MagicMock()
    df.schema.fields = []
    for name, kind in [("id", "LongType"), ("sub", "StringType"), ("cob_dt", "DateType"), ("balance", "DecimalType")]:
        f = MagicMock()
        f.name = name
        f.dataType = _fake_type(kind, 18, 2)
        df.schema.fields.append(f)
    df.count.return_value = 2
    return df


def test_definition_preserves_order_and_rejects_missing_key():
    schema = _frame().schema
    names, definition = _imod._definition(schema, ["id", "sub"])
    assert names == ["id", "sub", "cob_dt", "balance"]
    assert '"balance" NUMERIC(18,2)' in definition
    with pytest.raises(ValueError, match="key"):
        _imod._definition(schema, ["unknown"])


def test_merge_changes_only_modified_rows_and_treats_tombstones_separately():
    sql = _imod._merge_sql("serving.x", ["id", "sub", "balance"], ["id", "sub"], "sync_rows")
    assert 's."id" = t."id" AND s."sub" = t."sub"' in sql
    assert 't."balance" IS DISTINCT FROM s."balance"' in sql
    assert "WHEN MATCHED AND s.__removed THEN DELETE" in sql
    assert "WHEN NOT MATCHED AND NOT s.__removed THEN INSERT" in sql


def _run(answers, *, retained=True, total=2, copied=2, full=False, reload_day=False, replace_day=False):
    spark = MagicMock()
    conn = spark._sc._jvm.java.sql.DriverManager.getConnection.return_value
    stmt = conn.createStatement.return_value
    stmt.executeUpdate.return_value = 1
    spark.sql.return_value.first.side_effect = [[101], [1] if retained else None]
    df = _frame()
    df.count.return_value = total
    with (
        patch.object(_imod, "_first", side_effect=answers),
        patch.object(_imod, "_read_snapshot", return_value=df) as read,
        patch.object(_imod, "_delta") as delta,
        patch.object(_imod, "_csv_copy", return_value=copied) as copy,
    ):
        try:
            n = _imod.upsert_table(
                spark,
                "lakehouse.serving.x",
                "serving.x",
                ["id", "sub"],
                "2026-12-11",
                {"user": "test", "password": "test"},
                full=full,
                reload_day=reload_day,
                replace_day=replace_day,
            )
        except Exception:
            conn.rollback.assert_called_once()
            conn.commit.assert_not_called()
            assert not any("INSERT INTO serving._sync_state" in c.args[0] for c in stmt.executeUpdate.call_args_list)
            raise
    conn.commit.assert_called_once()
    conn.close.assert_called_once()
    return n, [c.args[0] for c in stmt.executeUpdate.call_args_list], read, delta, copy


def test_bootstrap_builds_one_composite_index_after_copy():
    n, sql, _, _, copy = _run(["t", None])
    assert n == 2 and copy.call_args.args[3] == "serving.x"
    assert "CREATE TABLE serving.x" in sql[0]
    assert 'ADD PRIMARY KEY ("id", "sub")' in sql[1]
    assert not any("CREATE INDEX" in cmd for cmd in sql)
    assert "INSERT INTO serving._sync_state" in sql[-1]


def test_same_snapshot_skips_transfer():
    n, sql, _, _, copy = _run(["t", "x", "101"])
    assert n == 0 and not sql
    copy.assert_not_called()


def test_reload_only_with_matching_earlier_cursor():
    _, sql, _, delta, copy = _run(["t", "x", None, "1", "2"], reload_day=True)
    assert copy.call_args.kwargs["truncate_stmt"] is not None
    delta.assert_not_called()
    assert "INSERT INTO serving._sync_state" in sql[-1]
    with pytest.raises(ValueError, match="expected"):
        _run(["t", "x", None, "1", "1"], reload_day=True)
    _, sql, _, _, copy = _run(["t", "x", None, None, "1", "2"], reload_day=True)
    assert "truncate_stmt" not in copy.call_args.kwargs
    assert any("FULL JOIN" in statement for statement in sql)


def test_delta_pins_both_versions_and_does_not_prune_unchanged_keys():
    _, sql, read, delta, copy = _run(["t", "x", "100", "1", "2"], copied=1)
    assert [c.args[2] for c in read.call_args_list] == [101, 100]
    assert copy.call_args.args[1] is delta.return_value
    assert not any("FULL JOIN" in cmd for cmd in sql)
    assert "INSERT INTO serving._sync_state" in sql[-1]


@pytest.mark.parametrize("full", [True, False])
def test_forced_or_expired_reconciliation_prunes_absent_rows(full):
    _, sql, _, delta, _ = _run(["t", "x"] + ([] if full else ["100"]) + ["1", "2"], retained=False, full=full)
    delta.assert_not_called()
    assert any("FULL JOIN serving.x" in cmd and "IS DISTINCT FROM" in cmd for cmd in sql)
    assert any("MERGE INTO serving.x t USING sync_changes" in cmd for cmd in sql)
    assert "INSERT INTO serving._sync_state" in sql[-1]


@pytest.mark.parametrize(
    "answers,kwargs,reason",
    [
        (["t", "x", None], {"total": 0}, "empty snapshot"),
        (["t", None], {"copied": 1}, "Expected"),
        (["t", "x", "100", "1", "1"], {}, "expected"),
        (["f"], {}, "writer"),
    ],
)
def test_abort_without_advancing_checkpoint(answers, kwargs, reason):
    with pytest.raises((ValueError, RuntimeError), match=reason):
        _run(answers, **kwargs)


def test_day_replace_is_limited_to_the_two_transaction_mirrors():
    config = _imod.load_config(_imod.CONFIG_FILE)
    assert {spec["name"] for spec in config["tables"] if spec.get("replace_day")} == {
        "aml_monitoring_current",
        "fraud_risk_txn_current",
    }


def test_advancing_mirror_skips_staging_and_checks_both_counts():
    _, sql, _, delta, copy = _run(["t", "x", None, "1", "2"], replace_day=True)
    assert copy.call_args.args[3] == "serving.x"
    assert copy.call_args.kwargs["replace_stmt"] is not None
    assert not any("sync_rows" in query for query in sql)
    delta.assert_not_called()
    for copied, actual in [(1, "2"), (2, "1")]:
        with pytest.raises(ValueError, match="expected"):
            _run(["t", "x", None, "1", actual], copied=copied, replace_day=True)


def test_explicit_modes_and_same_day_take_precedence_over_day_replace():
    _, _, _, _, copy = _run(["t", "x", None, "1", "2"], replace_day=True, reload_day=True)
    assert "truncate_stmt" in copy.call_args.kwargs
    _, _, _, _, copy = _run(["t", "x", "101"], replace_day=True)
    copy.assert_not_called()
    _, _, _, delta, copy = _run(["t", "x", "100", "1", "2"], replace_day=True)
    delta.assert_called_once()
    assert copy.call_args.args[3] == "sync_rows"


@pytest.mark.parametrize("full", [False, True])
def test_replace_falls_back_for_full_or_missing_earlier_cursor(full):
    _, sql, _, _, copy = _run(["t", "x"] + ([] if full else [None, None]) + ["1", "2"], replace_day=True, full=full)
    assert copy.call_args.args[3] == "sync_rows"
    assert any("FULL JOIN serving.x" in cmd for cmd in sql)


@pytest.mark.parametrize("referenced", [False, True])
def test_replace_locks_and_rechecks_foreign_keys_before_delete(referenced):
    spark = MagicMock()
    spark.sparkContext.master = "local[2]"
    stmt = MagicMock()
    conn = MagicMock()
    with patch.object(_imod, "_first", return_value="1" if referenced else None):
        if referenced:
            with pytest.raises(ValueError, match="referenced mirror"):
                _imod._csv_copy(spark, MagicMock(), conn, "serving.x", replace_stmt=stmt)
            conn.getCopyAPI.assert_not_called()
        else:
            _imod._csv_copy(spark, MagicMock(), conn, "serving.x", replace_stmt=stmt)
    statements = [c.args[0] for c in stmt.executeUpdate.call_args_list]
    assert "LOCK TABLE serving.x IN SHARE ROW EXCLUSIVE MODE" in statements
    assert ("DELETE FROM serving.x" in statements) is not referenced
    assert not any("TRUNCATE" in cmd for cmd in statements)


@pytest.mark.integration
def test_snapshot_diff_preserves_nulls_and_unchanged_composite_keys(tmp_path):
    session = pytest.importorskip("pyspark.sql").SparkSession
    spark = (
        session.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path))
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        cols = "id long, kind string, value string, cob_dt string"
        day = "2026-12-11"
        old = spark.createDataFrame([(1, "a", None, day), (1, "b", "x", day), (2, "c", "z", day)], cols)
        new = spark.createDataFrame([(1, "a", None, day), (1, "b", None, day), (3, "c", "z", day)], cols)
        diff = _imod._delta(new, old, ["id", "kind"]).collect()
        assert sorted(tuple(row) for row in diff) == [
            (1, "b", None, day, False),
            (2, "c", None, None, True),
            (3, "c", "z", day, False),
        ]
    finally:
        spark.stop()


def test_autovacuum_only_tunes_replace_day_mirrors():
    _, sql, *_ = _run(["t", None], replace_day=True)
    tuning = next(s for s in sql if "autovacuum" in s)
    assert "autovacuum_vacuum_scale_factor=0.02" in tuning
    assert "autovacuum_analyze_scale_factor=0.01" in tuning
    _, sql, *_ = _run(["t", None])
    assert not any("autovacuum" in s for s in sql)
