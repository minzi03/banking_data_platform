"""Regression checks for the Superset 3.1 dashboard definitions. No Superset install required."""

import json
import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2] / "docker" / "superset"
BI = runpy.run_path(str(ROOT / "import_dashboards.py"))
PAGES = [json.loads(path.read_text(encoding="utf8")) for path in sorted((ROOT / "dashboards").glob("*.json"))]


def test_collection_and_shared_datasets():
    assert sorted(p["slug"] for p in PAGES) == sorted(BI["ORDER"])
    sources = {}
    for page in PAGES:
        source = page["source"]
        assert page["sql"].endswith(" FROM iceberg.serving." + source)
        assert "SELECT *" not in page["sql"]
        assert all(field not in page["sql"] for field in ("full_name", "counter_account", "description"))
        spec = tuple(page[k] for k in ("sql", "fields", "nums", "dates"))
        assert sources.setdefault(source, spec) == spec
    assert len(sources) == 4


@pytest.mark.parametrize("page", PAGES, ids=lambda page: page["slug"])
def test_chart_bindings_and_filter_scope(page):
    dataset = SimpleNamespace(id=82)
    charts = []
    columns = set((page["fields"] + " " + page["dates"] + " snapshot_day").split())
    for i, spec in enumerate(page["charts"]):
        chart = SimpleNamespace(id=i + 5, uuid=BI["uid"](page["slug"] + "/" + str(i)))
        BI["form"](i, spec, dataset, chart)
        form = json.loads(chart.params)
        assert form["datasource"] == "82__table"
        assert form["slice_id"] == chart.id
        if i < 4:
            assert form["metric"]["sqlExpression"] and form["viz_type"] == "big_number_total"
        else:
            assert spec[2] in columns
        charts.append(chart)
    assert len(charts) == 8
    layout = BI["layout"](page, PAGES, charts)
    assert len(layout["GRID_ID"]["children"]) == 4
    ids = []
    for rid in layout["GRID_ID"]["children"]:
        cells = [layout[item]["meta"] for item in layout[rid]["children"]]
        assert sum(c["width"] for c in cells) == 12
        ids.extend(c["chartId"] for c in cells if "chartId" in c)
    assert ids == [c.id for c in charts]
    for f in BI["filters"](page, dataset):
        if f["filterType"] == "filter_select":
            target = f["targets"][0]
            assert target["column"]["name"] in columns and target["datasetId"] == 82
        assert not f["scope"]["excluded"]
