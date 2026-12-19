"""Protect the disposable fixture boundary and multi-customer pruning probe."""

from unittest.mock import MagicMock

import pytest

from scripts.benchmark import customer_layout as layout
from scripts.benchmark import gold_pruning as probe

LIMIT = 6144 * 1024**2


def test_guard_rejects_wrong_project_or_budget():
    layout.guard("bankdrair771", LIMIT, 0)
    for values in [
        ("docker", LIMIT, 0),
        ("bankstress", LIMIT, 0),
        ("bankdrair771", LIMIT, 1),
        ("bankdrair771", LIMIT * 2, 0),
    ]:
        with pytest.raises(ValueError):
            layout.guard(*values)


def test_range_by_customer_and_sort_by_risk():
    df = MagicMock()
    sorted_frame = df.repartitionByRange.return_value.sortWithinPartitions
    writer = sorted_frame.return_value.writeTo.return_value
    writer.option.return_value = writer
    layout.write_ranges(df, "lakehouse.gold.fraud_risk_txn", "risk_level")
    df.repartitionByRange.assert_called_once_with(2, "customer_id")
    sorted_frame.assert_called_once_with("risk_level", "customer_id")
    writer.option.assert_any_call("distribution-mode", "none")
    writer.option.assert_any_call("write.parquet.row-group-size-bytes", "16777216")
    writer.overwritePartitions.assert_called_once()


def test_customer_probes_cover_ranges_and_boundary():
    cases = {}
    candidates = [{}, {}]
    layouts = [[[0, 1, 1, 100, 100]], [[0, 1, 1, 50, 50], [0, 1, 50, 100, 50]]]
    probe.add_probes(cases, candidates, layouts, [1, 50, 100], 1)
    assert cases["customer_high"] == "customer_id = 100"
    assert candidates[1] == {"customer_low": 1, "customer_median": 2, "customer_high": 1}
    assert candidates[0]["customer_median"] == 1
    with pytest.raises(ValueError):
        probe.add_probes(cases, candidates, layouts, [1, 1, 100], 1)


def test_setup_refuses_unowned_volumes(monkeypatch):
    from scripts import disaster_recovery as dr
    from scripts import dr_stack

    start = MagicMock()
    monkeypatch.setattr(dr_stack, "start", start)
    monkeypatch.setattr(dr, "inventory", lambda p: {})
    monkeypatch.setattr(dr, "docker", lambda *args: "another-project")
    with pytest.raises(ValueError, match="owned"):
        layout.setup("bankdrair771")
    start.assert_not_called()
