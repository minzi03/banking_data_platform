"""
Integration tests for ETL pipeline validation.

These tests verify the end-to-end ETL flow:
- Bronze: Data ingestion from PostgreSQL
- Silver: SCD Type 1/2 transformations
- Gold: Mart aggregations

Requires Docker stack running (PostgreSQL, MinIO, Spark, Trino).
"""

import pytest

from .trino_client import run_trino_query


def get_row_count(table: str, catalog: str = "iceberg", schema: str = "bronze") -> int:
    """Get row count for a table."""
    result = run_trino_query(f"SELECT COUNT(*) FROM {table}", catalog, schema)
    return int(result[0]) if result else 0


# ---------------------------------------------------------------------------
# Bronze Layer Tests
# ---------------------------------------------------------------------------


class TestBronzeLayer:
    """Test Bronze layer data ingestion."""

    @pytest.mark.integration
    def test_bronze_core_customer_exists(self):
        """Bronze core_customer table should exist and have data."""
        count = get_row_count("core_customer", schema="bronze")
        assert count > 0, "core_customer table is empty"

    @pytest.mark.integration
    def test_bronze_core_account_exists(self):
        """Bronze core_account table should exist and have data."""
        count = get_row_count("core_account", schema="bronze")
        assert count > 0, "core_account table is empty"

    @pytest.mark.integration
    def test_bronze_core_branch_exists(self):
        """Bronze core_branch table should exist and have data."""
        count = get_row_count("core_branch", schema="bronze")
        assert count > 0, "core_branch table is empty"

    @pytest.mark.integration
    def test_bronze_core_product_exists(self):
        """Bronze core_product table should exist and have data."""
        count = get_row_count("core_product", schema="bronze")
        assert count > 0, "core_product table is empty"

    @pytest.mark.integration
    def test_bronze_row_counts_reasonable(self):
        """Bronze tables should be non-empty.

        Không ghim volume: CI seed bằng `--scale 0.01` nên số dòng nhỏ hơn
        production nhiều bậc. Ghim ở đây sẽ đỏ mỗi lần đổi scale, mà không
        bảo vệ thêm được gì — cái cần bắt là bảng rỗng.
        """
        tables = ["core_customer", "core_account", "core_branch", "core_product"]

        for table in tables:
            count = get_row_count(table, schema="bronze")
            assert count > 0, f"{table} rỗng — Bronze chưa load được gì"


# ---------------------------------------------------------------------------
# Silver Layer Tests
# ---------------------------------------------------------------------------


class TestSilverLayer:
    """Test Silver layer transformations."""

    @pytest.mark.integration
    def test_silver_dim_branch_exists(self):
        """Silver dim_branch table should exist and have data."""
        count = get_row_count("dim_branch", schema="silver")
        assert count > 0, "dim_branch table is empty"

    @pytest.mark.integration
    def test_silver_dim_product_exists(self):
        """Silver dim_product table should exist and have data."""
        count = get_row_count("dim_product", schema="silver")
        assert count > 0, "dim_product table is empty"

    @pytest.mark.integration
    def test_silver_scd_type2_has_current_records(self):
        """Silver SCD Type 2 tables should have current records."""
        # Check dim_customer has is_current flag
        result = run_trino_query("SELECT COUNT(*) FROM dim_customer WHERE is_current = 1", schema="silver")
        current_count = int(result[0]) if result else 0
        assert current_count > 0, "dim_customer has no current records"

    @pytest.mark.integration
    def test_silver_scd_type2_has_history(self):
        """Silver SCD Type 2 tables should have historical records."""
        # Check dim_customer has both current and historical
        result = run_trino_query("SELECT is_current, COUNT(*) FROM dim_customer GROUP BY is_current", schema="silver")
        # Should have at least 2 rows (current=0 and current=1)
        assert len(result) >= 2, "dim_customer doesn't have both current and historical records"


# ---------------------------------------------------------------------------
# Gold Layer Tests
# ---------------------------------------------------------------------------


class TestGoldLayer:
    """Test Gold layer mart aggregations."""

    @pytest.mark.integration
    def test_gold_mart_customer_360_exists(self):
        """Gold mart_customer_360 table should exist and have data."""
        count = get_row_count("mart_customer_360", schema="gold")
        assert count > 0, "mart_customer_360 table is empty"

    @pytest.mark.integration
    def test_gold_rfm_segment_exists(self):
        """Gold rfm_segment table should exist and have data."""
        count = get_row_count("rfm_segment", schema="gold")
        assert count > 0, "rfm_segment table is empty"

    @pytest.mark.integration
    def test_gold_churn_prediction_exists(self):
        """Gold churn_prediction table should exist and have data."""
        count = get_row_count("churn_prediction", schema="gold")
        assert count > 0, "churn_prediction table is empty"

    @pytest.mark.integration
    def test_gold_customer_360_has_all_columns(self):
        """Gold mart_customer_360 should have expected columns."""
        result = run_trino_query("SHOW COLUMNS FROM mart_customer_360", schema="gold")
        # Should have multiple columns
        assert len(result) > 10, f"mart_customer_360 has only {len(result)} columns"

    @pytest.mark.integration
    def test_gold_rfm_segments_valid(self):
        """Gold rfm_segment should have valid segment values."""
        result = run_trino_query("SELECT DISTINCT rfm_segment FROM rfm_segment ORDER BY rfm_segment", schema="gold")
        valid_segments = {
            "Champions",
            "Loyal Customers",
            "Potential Loyalists",
            "At Risk",
            "New Customers",
            "Hibernating",
        }

        actual_segments = set(result)
        # At least some valid segments should exist
        assert len(actual_segments.intersection(valid_segments)) > 0, (
            f"No valid RFM segments found. Got: {actual_segments}"
        )


# ---------------------------------------------------------------------------
# Cross-Layer Tests
# ---------------------------------------------------------------------------


class TestCrossLayer:
    """Test cross-layer data consistency."""

    @pytest.mark.integration
    def test_bronze_to_silver_customer_count(self):
        """Silver should have fewer or equal customers than Bronze (after dedup)."""
        bronze_count = get_row_count("core_customer", schema="bronze")
        silver_count = get_row_count("dim_customer", schema="silver")  # noqa: F841

        # Silver current records should be <= Bronze (after SCD2)
        result = run_trino_query("SELECT COUNT(*) FROM dim_customer WHERE is_current = 1", schema="silver")
        silver_current = int(result[0]) if result else 0

        assert silver_current <= bronze_count, f"Silver current ({silver_current}) > Bronze ({bronze_count})"

    @pytest.mark.integration
    def test_gold_customer_count_matches_silver(self):
        """Compare one Gold snapshot to Silver versions valid on the same day."""
        result = run_trino_query(
            """
            WITH latest AS (SELECT MAX(cob_dt) AS d FROM gold.mart_customer_360)
            SELECT
                (SELECT COUNT(*) FROM gold.mart_customer_360 WHERE cob_dt = (SELECT d FROM latest)),
                (SELECT COUNT(*) FROM silver.dim_customer
                 WHERE (SELECT d FROM latest) BETWEEN effective_from AND effective_to)
            """,
            schema="gold",
        )
        gold_count, silver_count = map(int, result[0].split(","))
        assert gold_count > 0 and silver_count > 0

        # Allow 10% difference due to filtering
        assert abs(gold_count - silver_count) / max(silver_count, 1) < 0.1, (
            f"Gold ({gold_count}) differs significantly from Silver ({silver_count})"
        )
