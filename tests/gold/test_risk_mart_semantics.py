"""
Ngữ nghĩa của hai mart rủi ro — `aml_monitoring` và `loan_portfolio_risk`.

Hai lỗi, cùng một kiểu: cột trông hợp lý, không check nào đỏ, nhưng nói sai.

- `aml_monitoring` so `debit_credit` với 'CREDIT' / 'DEBIT', trong khi nguồn chỉ
  cho 'D' / 'C' (CHECK ở docker/init_postgres/01_ddl_core_banking.sql). Tổng
  credit/debit luôn bằng 0 — trong một CTE mà không cột nào ra tới SELECT cuối.
- `loan_portfolio_risk.npl_proxy` bằng đúng `total_outstanding`: đọc như dư nợ
  xấu, thực chất là tổng dư nợ.

Phần tĩnh chạy trong unit CI. Phần Spark (`-m integration`) chạy SQL THẬT từ
YAML trên dữ liệu in-memory, trong job Gold Spark Regression:

    pytest tests/gold/test_risk_mart_semantics.py -m integration
"""

from __future__ import annotations

import os
import re
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ETL_ROOT = PROJECT_ROOT / "code_etl"
SOURCE_DDL = PROJECT_ROOT / "docker" / "init_postgres" / "01_ddl_core_banking.sql"
COB_DT = "2025-12-31"


def _job_sql() -> dict[str, str]:
    """SQL của mọi job YAML, bỏ comment `--` để comment không bị tính là code."""
    out = {}
    for path in sorted(ETL_ROOT.rglob("*.yml")):
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(config, dict) and isinstance(config.get("sql"), str):
            sql = re.sub(r"--[^\n]*", "", config["sql"])
            out[path.relative_to(PROJECT_ROOT).as_posix()] = sql
    return out


JOB_SQL = _job_sql()


# ---------------------------------------------------------------------------
# Tĩnh — unit CI
# ---------------------------------------------------------------------------


def test_inputs_are_found():
    assert len(JOB_SQL) >= 40, "glob hỏng? quá ít job SQL"
    assert "code_etl/gold/risk/aml_monitoring.yml" in JOB_SQL


def test_source_allows_only_d_and_c():
    """Nếu nguồn đổi miền giá trị, test dưới phải đổi theo — không âm thầm lệch."""
    assert re.search(r"CHECK\s*\(\s*debit_credit\s+IN\s*\(\s*'D'\s*,\s*'C'\s*\)\s*\)", SOURCE_DDL.read_text())


def _debit_credit_literals(sql: str) -> list[str]:
    found = re.findall(r"debit_credit\s*(?:=|<>|!=)\s*'([^']*)'", sql, re.IGNORECASE)
    for group in re.findall(r"debit_credit\s+(?:NOT\s+)?IN\s*\(([^)]*)\)", sql, re.IGNORECASE):
        found += re.findall(r"'([^']*)'", group)
    return found


def test_debit_credit_is_compared_with_source_values():
    wrong = {
        path: sorted(set(lits) - {"D", "C"})
        for path, sql in JOB_SQL.items()
        if (lits := _debit_credit_literals(sql)) and set(lits) - {"D", "C"}
    }
    assert not wrong, f"debit_credit chỉ nhận 'D' / 'C' ở nguồn, nhưng SQL so với: {wrong}"


def test_literal_scanner_sees_the_old_bug():
    """Chứng minh scanner bắt được đúng dạng lỗi cũ — không pass vì mù."""
    old = "SUM(CASE WHEN debit_credit='CREDIT' THEN txn_amount ELSE 0 END)"
    assert _debit_credit_literals(old) == ["CREDIT"]


_CTE_NAME = re.compile(r"(?:\bWITH|,)\s*([a-z_][a-z0-9_]*)\s+AS\s*\(", re.IGNORECASE)


def _unused_ctes(sql: str) -> list[str]:
    return [
        name
        for name in dict.fromkeys(_CTE_NAME.findall(sql))
        if len(re.findall(rf"\b{re.escape(name)}\b", sql, re.IGNORECASE)) < 2
    ]


def test_no_gold_or_silver_cte_is_defined_but_never_read():
    """CTE không ai đọc là code chết — nơi `customer_stats` của AML tính sai mà không ai thấy."""
    unused = {path: names for path, sql in JOB_SQL.items() if (names := _unused_ctes(sql))}
    assert not unused, f"CTE được khai nhưng không được đọc: {unused}"


def test_cte_scanner_sees_an_unused_cte():
    sql = "WITH a AS (SELECT 1), dead AS (SELECT 2) SELECT * FROM a"
    assert _unused_ctes(sql) == ["dead"]


def test_npl_proxy_is_not_total_outstanding():
    sql = JOB_SQL["code_etl/gold/risk/loan_portfolio_risk.yml"]
    npl = re.search(r"([^\n]*)\bAS\s+npl_proxy\b", sql).group(1)
    assert "total_outstanding" not in npl, f"npl_proxy lại tính từ total_outstanding: {npl.strip()}"


# ---------------------------------------------------------------------------
# Chạy thật trên Spark — Gold Spark Regression
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark", reason="pyspark không có trong CI env")
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    session = (
        SparkSession.builder.appName("risk-mart-semantics")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _gold_sql(name: str) -> str:
    sys.path.insert(0, str(ETL_ROOT / "shared"))
    from utils.sql_renderer import render_sql

    config = yaml.safe_load(next((ETL_ROOT / "gold").glob(f"*/{name}")).read_text(encoding="utf-8"))
    return render_sql(config["sql"], {"cob_dt": COB_DT}).replace("lakehouse.silver.", "")


@pytest.mark.integration
def test_npl_proxy_sums_overdue_and_written_off_outstanding(spark):
    cob = date.fromisoformat(COB_DT)
    spark.createDataFrame(
        [
            ("B1", "LOAN001", 1, Decimal("1000"), Decimal("100"), "ACTIVE"),
            ("B1", "LOAN001", 2, Decimal("1000"), Decimal("50"), "OVERDUE"),
            ("B1", "LOAN001", 3, Decimal("1000"), Decimal("20"), "WRITTEN_OFF"),
            ("B1", "LOAN001", 4, Decimal("1000"), Decimal("0"), "CLOSED"),
        ],
        "branch_code string, product_code string, loan_id bigint, loan_amount decimal(18,2), "
        "outstanding_balance decimal(18,2), loan_status string",
    ).createOrReplaceTempView("dim_loan")
    # dim_branch là SCD2: Gold chọn version hiệu lực tại cob_dt.
    spark.createDataFrame(
        [("B1", "Chi nhánh 1", date(2025, 1, 1), date(9999, 12, 31))],
        "branch_code string, branch_name string, effective_from date, effective_to date",
    ).createOrReplaceTempView("dim_branch")
    spark.createDataFrame(
        [(10, 1, "PAID", Decimal("0"), cob)],
        "payment_id bigint, loan_id bigint, payment_status string, penalty decimal(18,2), cob_dt date",
    ).createOrReplaceTempView("fact_loan_payment")

    result = spark.sql(_gold_sql("loan_portfolio_risk.yml"))
    row = result.collect()[0]
    assert row.total_outstanding == Decimal("170.00")
    assert row.npl_proxy == Decimal("70.00"), "OVERDUE 50 + WRITTEN_OFF 20; ACTIVE và CLOSED không phải nợ xấu"

    # Kiểu kết quả = DDL. Bảng tạo từ schema kết quả (gold_job khi bảng chưa có)
    # từng lệch DDL ở 4 cột tiền: SUM ra DECIMAL(28/29,2) (drift DAG, 2026-09-29).
    # Nạp ddl_schema.py theo đường dẫn: `import governance` kéo pydantic, mà job CI
    # Gold Spark Regression không cài (ddl_schema chỉ dùng thư viện chuẩn).
    import importlib.util

    spec = importlib.util.spec_from_file_location("_ddl_schema", PROJECT_ROOT / "governance" / "ddl_schema.py")
    ddl = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ddl)
    declared_schemas, normalize_type = ddl.declared_schemas, ddl.normalize_type

    actual = {c: normalize_type(t) for c, t in result.dtypes}
    assert actual == declared_schemas()["lakehouse.gold.loan_portfolio_risk"]


@pytest.mark.integration
def test_aml_runs_and_keeps_one_row_per_transaction(spark):
    """Gỡ CTE chết không được làm hỏng SQL hay nhân dòng."""
    cob = date.fromisoformat(COB_DT)
    ts = datetime(2025, 12, 30, 3, 0)
    spark.createDataFrame(
        [
            (1, 100, 7, ts, Decimal("60000000"), "TRANSFER_OUT", "D", Decimal("0"), "ATM", "", "", cob),
            (2, 100, 7, ts, Decimal("70000000"), "TRANSFER_OUT", "D", Decimal("0"), "POS", "", "", cob),
            (3, 100, 7, ts, Decimal("10000"), "DEPOSIT", "C", Decimal("0"), "BRANCH", "", "", cob),
        ],
        "txn_id bigint, account_id bigint, customer_id bigint, txn_date timestamp, txn_amount decimal(18,2), "
        "txn_type string, debit_credit string, balance_after decimal(18,2), channel string, description string, "
        "counter_account string, cob_dt date",
    ).createOrReplaceTempView("fact_txn_account")
    spark.createDataFrame(
        [(7, "RETAIL", 1, date(2025, 1, 1), date(9999, 12, 31))],
        "customer_id bigint, customer_segment string, is_current int, effective_from date, effective_to date",
    ).createOrReplaceTempView("dim_customer")
    spark.createDataFrame(
        [(100, "B1", 1, date(2025, 1, 1), date(9999, 12, 31))],
        "account_id bigint, branch_code string, is_current int, effective_from date, effective_to date",
    ).createOrReplaceTempView("dim_account")
    spark.createDataFrame(
        [(7, ts, 1, "SUCCESS", 0, None, cob)],
        "customer_id bigint, transaction_date timestamp, location_id bigint, status string, is_fraud int, "
        "fraud_reason string, cob_dt date",
    ).createOrReplaceTempView("fact_online_transaction")
    spark.createDataFrame(
        [(1, "HCM", 0)], "location_id bigint, state string, is_high_risk_area int"
    ).createOrReplaceTempView("dim_location")

    rows = spark.sql(_gold_sql("aml_monitoring.yml")).collect()
    assert sorted(r.txn_id for r in rows) == [1, 2, 3]
    assert all(r.structuring_flag == 1 for r in rows), "2 giao dịch 50–99,99tr trong ngày → structuring"
    assert "total_credit" not in rows[0].asDict()


@pytest.mark.integration
@pytest.mark.parametrize("name", ["aml_monitoring.yml", "fraud_risk_txn.yml"])
def test_fraud_labels_match_unfiltered_customer_days(spark, name):
    """Compare every output column across the ICT midnight boundary (17:00 UTC)."""
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW fact_txn_account AS
        SELECT txn_id, 100 AS account_id, 7 AS customer_id, txn_date, 1000.00 AS txn_amount,
               'DEPOSIT' AS txn_type, 'C' AS debit_credit, 2000.00 AS balance_after, 'ATM' AS channel,
               '' AS description, '' AS counter_account, DATE '2025-12-31' AS cob_dt
        FROM VALUES
          (1, TIMESTAMP '2025-12-27 16:59:59'),
          (2, TIMESTAMP '2025-12-27 17:00:00'),
          (3, TIMESTAMP '2025-12-28 03:00:00'),
          (4, TIMESTAMP '2025-12-29 03:00:00'),
          (5, TIMESTAMP '2025-12-30 03:00:00'),
          (6, TIMESTAMP '2025-12-31 03:00:00') AS t(txn_id,txn_date)
    """)
    for table, fields in (
        ("dim_account", "100 AS account_id, 'B1' AS branch_code"),
        ("dim_customer", "7 AS customer_id, 'RETAIL' AS customer_segment"),
    ):
        spark.sql(f"""CREATE OR REPLACE TEMP VIEW {table} AS
            SELECT {fields}, 1 AS is_current, DATE '2025-01-01' AS effective_from, DATE '9999-12-31' AS effective_to""")
    spark.sql("""CREATE OR REPLACE TEMP VIEW dim_location AS
        SELECT 1 AS location_id, 'HCM' AS state, 0 AS is_high_risk_area""")
    spark.sql("""CREATE OR REPLACE TEMP VIEW fact_online_transaction AS
        SELECT customer_id, transaction_date, 1 AS location_id, status, is_fraud, fraud_reason, cob_dt
        FROM VALUES
          (7, TIMESTAMP '2025-12-27 16:59:59', 'SUCCESS', 0, 'ignored', DATE '2025-12-31'),
          (7, TIMESTAMP '2025-12-27 17:00:00', 'SUCCESS', 1, 'A', DATE '2025-12-31'),
          (7, TIMESTAMP '2025-12-28 02:00:00', 'SUCCESS', 1, 'B', DATE '2025-12-31'),
          (7, TIMESTAMP '2025-12-28 03:00:00', 'SUCCESS', 0, 'Z', DATE '2025-12-31'),
          (7, TIMESTAMP '2025-12-29 03:00:00', 'SUCCESS', NULL, 'ignored', DATE '2025-12-31'),
          (7, TIMESTAMP '2025-12-29 03:00:00', 'FAILED', 1, 'failed', DATE '2025-12-31'),
          (8, TIMESTAMP '2025-12-29 03:00:00', 'SUCCESS', 1, 'other', DATE '2025-12-31'),
          (7, TIMESTAMP '2025-12-30 03:00:00', 'SUCCESS', 1, NULL, DATE '2025-12-31'),
          (7, TIMESTAMP '2025-12-31 03:00:00', 'SUCCESS', 1, 'late', DATE '2026-01-01')
          AS t(customer_id,transaction_date,status,is_fraud,fraud_reason,cob_dt)
    """)
    sql = _gold_sql(name)
    predicate = "AND is_fraud = 1"
    assert sql.count(predicate) == 1
    previous = spark.sql(sql.replace(predicate, "")).orderBy("txn_id")
    current = spark.sql(sql).orderBy("txn_id")
    assert current.schema == previous.schema
    rows = current.collect()
    assert rows == previous.collect()
    assert [row.is_fraud for row in rows] == [0, 1, 1, 0, 1, 0]
    if name == "aml_monitoring.yml":
        assert [row.fraud_reason for row in rows] == [None, "B", "B", None, None, None]
