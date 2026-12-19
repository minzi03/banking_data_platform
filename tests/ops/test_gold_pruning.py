"""The pruning probe must compare equivalent queries and alternate the first layout."""

from datetime import date

import pytest

from scripts.benchmark import gold_pruning as probe

DAY = date(2026, 12, 18)


def test_bounds_do_not_assume_correlated_columns():
    files = [[0, 0, 1, 50, 8], [0, 1, 50, 100, 9], [None, None, None, None, 1]]
    assert probe.candidate_files(files, 50, 1) == dict(all=3, flag=1, customer=2, both=1)
    assert probe.candidate_files(files, 1, 1)["both"] == 0


def test_comparison(monkeypatch):
    order = []

    def query(sql):
        if "min(customer_id)" in sql:
            return [[1, 77]], {}
        side = 1 if "VERSION AS OF 11 " in sql else 0
        order.append(side)
        return [[42, "10.00", "abc"]], dict(ms=2, cpu_ms=1, physical_bytes=6, processed_rows=1, splits=3)

    monkeypatch.setattr(probe, "execute", query)
    monkeypatch.setattr(probe, "inventory", lambda *_: [[0, 1, 1, 100, 42]])
    report = probe.run("aml_monitoring", 10, 11, DAY, 2)
    assert order == [0, 1] * 4 + [1, 0] * 4 + [0, 1] * 4
    assert len(report["records"]) == 16
    assert {r["iteration"] for r in report["records"]} == {1, 2}
    assert report["matched"]["both"] == 42


def test_rejects_inconsistent_results(monkeypatch):
    replies = iter([[[3, 77]], [[1, 2, "a"]], [[1, 2, "b"]]])
    monkeypatch.setattr(probe, "execute", lambda _: (next(replies), {}))
    monkeypatch.setattr(probe, "inventory", lambda *_: [[0, 3, 1, 100, 1]])
    with pytest.raises(ValueError, match="inconsistent"):
        probe.run("fraud_risk_txn", 10, 11, DAY, 2)


@pytest.mark.parametrize(
    "table,before,after,repeats",
    [("unknown", 10, 11, 2), ("aml_monitoring", 1, 1, 2), ("fraud_risk_txn", 0, 11, 4), ("fraud_risk_txn", 1, 11, 3)],
)
def test_rejects_invalid_comparisons(table, before, after, repeats):
    with pytest.raises(ValueError):
        probe.run(table, before, after, DAY, repeats)
