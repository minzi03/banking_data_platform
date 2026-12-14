"""
Tests for airflow/plugins/etl_flag.py

Covers:
  - _FLAG_SQL_RUNNING / _FLAG_SQL_SUCCESS: SQL template structure
  - make_start_flag_task: returns PostgresOperator with correct params
  - make_end_flag_task: returns PostgresOperator with correct params
  - Default cob_dt value
"""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

# Mock airflow modules before import
sys.modules["airflow"] = MagicMock()
sys.modules["airflow.providers"] = MagicMock()
sys.modules["airflow.providers.postgres"] = MagicMock()
sys.modules["airflow.providers.postgres.operators"] = MagicMock()
sys.modules["airflow.providers.postgres.operators.postgres"] = MagicMock()

# Airflow đặt plugins folder vào sys.path; etl_flag import `cob_dt` từ đó.
sys.path.insert(0, str(PROJECT_ROOT / "airflow" / "plugins"))
from cob_dt import COB_DT  # noqa: E402

# Import via importlib
_spec = importlib.util.spec_from_file_location(
    "etl_flag_mod", str(PROJECT_ROOT / "airflow" / "plugins" / "etl_flag.py")
)
_efmod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_efmod)

_FLAG_SQL_RUNNING = _efmod._FLAG_SQL_RUNNING
_FLAG_SQL_SUCCESS = _efmod._FLAG_SQL_SUCCESS
make_start_flag_task = _efmod.make_start_flag_task
make_end_flag_task = _efmod.make_end_flag_task
POSTGRES_ETL_CONN_ID = _efmod.POSTGRES_ETL_CONN_ID

# Get the mocked PostgresOperator to inspect call args
_mock_postgres_op = sys.modules["airflow.providers.postgres.operators.postgres"].PostgresOperator


class TestFlagSqlTemplates:
    """Tests for the SQL template strings."""

    def test_running_sql_has_insert(self):
        assert "INSERT INTO" in _FLAG_SQL_RUNNING
        assert "flag_job_etl" in _FLAG_SQL_RUNNING

    def test_running_sql_has_status_r(self):
        assert "'R'" in _FLAG_SQL_RUNNING

    def test_success_sql_has_status_s(self):
        assert "'S'" in _FLAG_SQL_SUCCESS

    def test_success_sql_has_insert(self):
        assert "INSERT INTO" in _FLAG_SQL_SUCCESS
        assert "flag_job_etl" in _FLAG_SQL_SUCCESS

    def test_both_sqls_have_parameters(self):
        assert "%(dag_id)s" in _FLAG_SQL_RUNNING
        assert "%(dag_id)s" in _FLAG_SQL_SUCCESS
        assert "%(cob_dt)s" in _FLAG_SQL_RUNNING
        assert "%(cob_dt)s" in _FLAG_SQL_SUCCESS

    def test_running_sql_has_start_time(self):
        assert "start_time" in _FLAG_SQL_RUNNING

    def test_success_sql_has_end_time(self):
        assert "end_time" in _FLAG_SQL_SUCCESS


class TestMakeStartFlagTask:
    """Tests for make_start_flag_task factory."""

    def _get_call_kwargs(self):
        """Extract kwargs from the most recent PostgresOperator call."""
        _mock_postgres_op.reset_mock()
        dag = MagicMock()
        task = make_start_flag_task("start", "test_dag", "bronze", dag)  # noqa: F841
        # PostgresOperator is called as PostgresOperator(...)
        last_call = _mock_postgres_op.call_args
        return last_call.kwargs if last_call else {}

    def test_returns_operator(self):
        """Should return a callable (mocked PostgresOperator)."""
        dag = MagicMock()
        task = make_start_flag_task("start", "test_dag", "bronze", dag)
        assert task is not None

    def test_default_cob_dt_is_shared_template(self):
        """Default cob_dt = cob_dt.COB_DT (ngày ICT), không phải `{{ ds }}` (ngày UTC)."""
        kwargs = self._get_call_kwargs()
        assert kwargs.get("parameters", {}).get("cob_dt") == COB_DT

    def test_custom_cob_dt(self):
        """Should accept custom cob_dt value."""
        _mock_postgres_op.reset_mock()
        dag = MagicMock()
        task = make_start_flag_task("start", "test_dag", "bronze", dag, cob_dt="2025-01-15")  # noqa: F841
        kwargs = _mock_postgres_op.call_args.kwargs
        assert kwargs.get("parameters", {}).get("cob_dt") == "2025-01-15"

    def test_passes_dag_id_and_layer(self):
        """Should pass dag_id and layer in parameters."""
        kwargs = self._get_call_kwargs()
        params = kwargs.get("parameters", {})
        assert params.get("dag_id") == "test_dag"
        assert params.get("layer") == "bronze"

    def test_uses_correct_conn_id(self):
        """Should use the ETL Postgres connection ID."""
        kwargs = self._get_call_kwargs()
        assert kwargs.get("postgres_conn_id") == "postgres-etl"

    def test_uses_correct_sql(self):
        """Should use the running flag SQL."""
        kwargs = self._get_call_kwargs()
        assert kwargs.get("sql") == _FLAG_SQL_RUNNING


class TestMakeEndFlagTask:
    """Tests for make_end_flag_task factory."""

    def _get_call_kwargs(self):
        """Extract kwargs from the most recent PostgresOperator call."""
        _mock_postgres_op.reset_mock()
        dag = MagicMock()
        task = make_end_flag_task("end", "test_dag", "bronze", dag)  # noqa: F841
        last_call = _mock_postgres_op.call_args
        return last_call.kwargs if last_call else {}

    def test_returns_operator(self):
        """Should return a callable (mocked PostgresOperator)."""
        dag = MagicMock()
        task = make_end_flag_task("end", "test_dag", "bronze", dag)
        assert task is not None

    def test_default_cob_dt_is_shared_template(self):
        """Default cob_dt = cob_dt.COB_DT (ngày ICT), không phải `{{ ds }}` (ngày UTC)."""
        kwargs = self._get_call_kwargs()
        assert kwargs.get("parameters", {}).get("cob_dt") == COB_DT

    def test_custom_cob_dt(self):
        """Should accept custom cob_dt value."""
        _mock_postgres_op.reset_mock()
        dag = MagicMock()
        task = make_end_flag_task("end", "test_dag", "bronze", dag, cob_dt="2025-06-01")  # noqa: F841
        kwargs = _mock_postgres_op.call_args.kwargs
        assert kwargs.get("parameters", {}).get("cob_dt") == "2025-06-01"

    def test_uses_correct_sql(self):
        """Should use the success flag SQL."""
        kwargs = self._get_call_kwargs()
        assert kwargs.get("sql") == _FLAG_SQL_SUCCESS


# ---------------------------------------------------------------------------
# upstream_success_sql — dòng cờ MỚI NHẤT phải là S
# ---------------------------------------------------------------------------

import sqlite3  # noqa: E402

upstream_success_sql = _efmod.upstream_success_sql


def _run_sensor_sql(rows: list[tuple[str, str, str]]) -> bool:
    """Chạy SQL của sensor trên SQLite (bỏ tiền tố DATE — cú pháp riêng của Postgres)."""
    db = sqlite3.connect(":memory:")
    db.execute("ATTACH ':memory:' AS opslakehouse")
    db.execute(
        "CREATE TABLE opslakehouse.flag_job_etl (id INTEGER PRIMARY KEY AUTOINCREMENT, job_name TEXT, status TEXT, cob_dt TEXT)"
    )
    db.executemany("INSERT INTO opslakehouse.flag_job_etl (job_name, status, cob_dt) VALUES (?, ?, ?)", rows)
    sql = upstream_success_sql("bronze_core_banking_dag", "2026-09-29").replace("DATE '", "'")
    return db.execute(sql).fetchone() is not None


class TestUpstreamSuccessSql:
    JOB, COB = "bronze_core_banking_dag", "2026-09-29"

    def test_first_run_done(self):
        assert _run_sensor_sql([(self.JOB, "R", self.COB), (self.JOB, "S", self.COB)])

    def test_first_run_in_progress(self):
        assert not _run_sensor_sql([(self.JOB, "R", self.COB)])

    def test_rerun_hides_the_old_success(self):
        """Stack 2026-09-30: nạp lại cob_dt 2026-09-29 — S của lượt trước vẫn còn; bản cũ
        (có S nào không) cho downstream chạy ngay trong lúc upstream đang ghi lại."""
        assert not _run_sensor_sql([(self.JOB, "R", self.COB), (self.JOB, "S", self.COB), (self.JOB, "R", self.COB)])

    def test_rerun_done(self):
        rows = [
            (self.JOB, "R", self.COB),
            (self.JOB, "S", self.COB),
            (self.JOB, "R", self.COB),
            (self.JOB, "S", self.COB),
        ]
        assert _run_sensor_sql(rows)

    def test_other_dates_and_jobs_do_not_count(self):
        assert not _run_sensor_sql([(self.JOB, "S", "2026-09-28"), ("silver_all_dag", "S", self.COB)])

    def test_old_query_would_have_passed_the_rerun(self):
        """Đối chứng: câu hỏi cũ 'có S nào' trả True cho kịch bản chạy lại đang dở."""
        db = sqlite3.connect(":memory:")
        db.execute("CREATE TABLE f (id INTEGER PRIMARY KEY AUTOINCREMENT, job_name TEXT, status TEXT, cob_dt TEXT)")
        db.executemany(
            "INSERT INTO f (job_name, status, cob_dt) VALUES (?, ?, ?)",
            [(self.JOB, "R", self.COB), (self.JOB, "S", self.COB), (self.JOB, "R", self.COB)],
        )
        old = "SELECT 1 FROM f WHERE job_name = ? AND status = 'S' AND cob_dt = ? LIMIT 1"
        assert db.execute(old, (self.JOB, self.COB)).fetchone() is not None


def test_demo_day_guard_only_applies_to_opted_in_sources(monkeypatch):
    from types import SimpleNamespace

    import pytest

    make_start_flag_task("start", "demo", "bronze", MagicMock(), check_demo_day=True)
    guard = _mock_postgres_op.call_args.kwargs["pre_execute"]
    assert guard is _efmod.require_demo_day
    make_start_flag_task("start", "other", "silver", MagicMock())
    assert _mock_postgres_op.call_args.kwargs["pre_execute"] is None

    variable, hooks = MagicMock(), MagicMock()
    monkeypatch.setitem(sys.modules, "airflow.models", variable)
    monkeypatch.setitem(sys.modules, "airflow.providers.postgres.hooks.postgres", hooks)
    variable.Variable.get.return_value = "2026-12-14"
    run = SimpleNamespace(conf={"cob_dt": "2026-12-13"})
    guard({"dag_run": run})
    hooks.PostgresHook.assert_not_called()
    run.conf["cob_dt"] = "2026-12-14"
    first = hooks.PostgresHook.return_value.get_first
    first.side_effect = [(None,), ("demo_day",), None, ("demo_day",), (1,)]
    for _ in range(2):
        with pytest.raises(RuntimeError, match="daily_demo_source"):
            guard({"dag_run": run})
    guard({"dag_run": run})
    assert "qr_sent" in first.call_args.args[0]
