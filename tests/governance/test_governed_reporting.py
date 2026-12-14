"""Regression tests for scoped reporting across the three engines."""

import json
import re
import runpy
from pathlib import Path

import pytest

from governance.rbac import CLASSIFICATION, CUSTOMERS, FRAUD, REPORTING, USERS, RBACManager
from scripts.cdc_exporter import governance_metrics
from scripts.generate_trino_access_control import Profile, build_rules
from scripts.governed_reporting import measure

ROOT = Path(__file__).resolve().parents[2]
BI = runpy.run_path(str(ROOT / "docker/superset/import_dashboards.py"))
SQL = (ROOT / "docker/init_postgres/25_governed_reporting.sql").read_text(encoding="utf-8")


@pytest.mark.parametrize("role", sorted(REPORTING))
def test_exact_scope(role):
    table, clause = BI["SCOPES"][role]
    rules = [r for r in build_rules()["tables"] if re.fullmatch(r["user"], role) and r["catalog"] == "iceberg"]
    assert len(rules) == 1
    rule = rules[0]
    assert (rule["schema"], rule["table"], rule["privileges"]) == ("serving", table, ["SELECT"])
    if role == "risk_review":
        assert rule["filter"] == "risk_level >= 2" and "2 · Cao" in clause and "3 · Rất cao" in clause
    else:
        assert rule["filter"] == clause == f"primary_branch_code = '{role[-5:].upper()}'"
        assert f"WHEN '{role}' THEN '{role[-5:].upper()}'" in SQL
    tiers = CLASSIFICATION[table]
    blocked = set((tiers["restricted"] + " " + tiers["confidential"]).split())
    assert {col["name"] for col in rule["columns"] if col["allow"] is False} == blocked
    assert "customer_id" in blocked and not blocked.intersection(tiers["internal"].split())
    manager = RBACManager()
    assert manager.has_access(role, "serving", table)
    assert not manager.has_access(role, "serving", table, "write")
    assert not manager.has_access(role, "serving", FRAUD if table == CUSTOMERS else CUSTOMERS)


def test_scoped_role_cannot_inherit_unrestricted_permissions(monkeypatch):
    monkeypatch.setattr(USERS["risk_review"], "roles", ["risk_review", "readonly"])
    with pytest.raises(ValueError, match="combine"):
        Profile("risk_review")


def test_dashboard_excludes_restricted_identifiers():
    for path in (ROOT / "docker/superset/dashboards").glob("*.json"):
        spec = json.loads(path.read_text(encoding="utf-8"))
        if spec["source"] in CLASSIFICATION:
            for col in CLASSIFICATION[spec["source"]]["restricted"].split():
                assert not re.search(rf"\b{col}\b", spec["sql"], re.I)
            assert "SELECT *" not in spec["sql"].upper()


def test_postgres_scope():
    assert SQL.count("SECURITY DEFINER SET search_path = pg_catalog, pg_temp") == 3
    assert "ENABLE ROW LEVEL SECURITY" in SQL and "principal = current_user AND actor = session_user" in SQL
    assert "GRANT SELECT ON serving." not in SQL
    for name in ("customer_metrics", "risk_metrics", "source_totals"):
        assert f"REVOKE ALL ON FUNCTION governed.{name}() FROM PUBLIC" in SQL


def test_no_stale_results_after_failure(tmp_path):
    path = tmp_path / "docker-governance.json"
    assert not governance_metrics(tmp_path)
    path.write_text(json.dumps(dict(ok=0, finished=3, roles=3)))
    assert governance_metrics(tmp_path) == ["bank_governance_success 0", "bank_governance_finished 3.0"]


def test_mismatched_totals_block_publication(monkeypatch):
    monkeypatch.setattr("scripts.governed_reporting.pg_sample", lambda *args: (["a", "b", "c"] * 6, 1))
    monkeypatch.setattr("scripts.governed_reporting.trino_sample", lambda *args: (["a", "b", "d"] * 6, 1))
    with pytest.raises(ValueError, match="Transaction counts"):
        measure()
