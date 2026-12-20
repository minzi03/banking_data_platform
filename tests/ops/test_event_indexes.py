"""Safety and measurement checks for the disposable PostgreSQL insert benchmark."""

import json

import pytest

from scripts.benchmark import event_indexes as bench


def test_only_shadow_tables_receive_inserts():
    queries = list(bench.statements())
    assert queries[0] == "BEGIN" and queries[-1] == "ROLLBACK"
    inserts = [q for q in queries if "INSERT INTO" in q]
    assert len(inserts) == 2 * (bench.WARM + bench.PAIRS) * len(bench.TABLES)
    assert all("INSERT INTO bench714." in q for q in inserts)
    assert "account_base" in inserts[0] and "account_indexed" in inserts[6]
    assert all("ON bench714." in q for q in queries if "CREATE INDEX" in q)


def test_daily_medians_exclude_warmup_and_require_complete_matching_samples():
    rows = []
    for i in range(bench.WARM + bench.PAIRS):
        for arm in ("base", "indexed"):
            for name in bench.TABLES:
                rows.append(
                    json.dumps([i, arm, name, dict(ms=500 if i < bench.WARM else 2, wal=10 if arm == "base" else 15)])
                )
    rows.extend(json.dumps(["parity", name, True, 120]) for name in bench.TABLES)
    result = bench.summarize("\n".join(rows))
    assert result["base"] == dict(ms=6, wal=30)
    assert result["indexed"] == dict(ms=6, wal=45)
    with pytest.raises(ValueError, match="Incomplete"):
        bench.summarize("\n".join(rows[1:]))
    with pytest.raises(ValueError, match="mismatch"):
        bench.summarize("\n".join(rows).replace("true", "false"))
    with pytest.raises(ValueError, match="WAL"):
        bench.summarize("\n".join(rows).replace('"wal": 10', '"wal": 0'))
