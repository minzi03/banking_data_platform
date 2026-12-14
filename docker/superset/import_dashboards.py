"""Provision the managed banking dashboards in Superset 3.1."""

import glob
import json
import os
from html import escape
from uuid import NAMESPACE_URL, uuid5

DASHBOARDS_DIR = os.getenv("DASHBOARDS_DIR", "/app/dashboards")
LABEL = {
    "customer_segment": "Phân khúc",
    "rfm_segment": "Nhóm RFM",
    "primary_branch_code": "Chi nhánh",
    "branch_code": "Chi nhánh",
    "product_code": "Sản phẩm",
    "loan_status": "Trạng thái",
    "channel": "Kênh",
    "risk_band": "Mức rủi ro",
    "merchant_category": "Ngành",
    "city": "Thành phố",
    "risk_category": "Mức rủi ro",
    "flow": "Chiều giao dịch",
    "primary_channel": "Kênh chính",
    "kyc_status": "KYC",
    "txn_type": "Loại giao dịch",
    "business_day": "Ngày",
    "snapshot_day": "Ngày chốt",
    "cohort": "Tháng đăng ký",
    "age_group": "Độ tuổi",
    "dpd_bucket": "Nhóm quá hạn",
}
ORDER = [
    "executive-summary",
    "customer-360",
    "loan-portfolio",
    "transaction-analytics",
    "fraud-monitoring",
    "merchant-payments",
]
CSS = """
.dashboard-content {background:#f1f5f8;}
.dashboard-component-chart-holder {border-radius:12px;border:1px solid #e0e7ef;box-shadow:0 2px 4px #17365308;}
.dashboard-component-chart-holder .header-title {color:#153955;font-weight:600;}
.dashboard-component-chart-holder .big_number_total .header-line {color:#006b70 !important;font-weight:600;}
.dashboard-component-chart-holder .superset-legacy-chart-big-number .header-line {color:#006b70 !important;}
.dashboard-component-chart-holder .chart-header {margin-bottom:4px;}
.dashboard-markdown .dashboard-component-chart-holder {background:linear-gradient(110deg,#102f49,#115969)!important;color:#e2f3fa;border-radius:12px!important;padding:16px 22px!important;border:0!important;}
.dashboard-content .dashboard-component-chart-holder {border-radius:12px!important;}
.dashboard-chart .header-title {font-weight:600!important;color:#1b3c58!important;}
.dashboard-component-chart-holder:has(.big_number_total) {border-top:3px solid #159c93!important;}
.dashboard-component-chart-holder:has(.big_number_total) .header-line {font-variant-numeric:tabular-nums;letter-spacing:-.5px;}
.dashboard-component-chart-holder table td {font-variant-numeric:tabular-nums;}
.dashboard-component-chart-holder table tbody tr:hover {background:#f0fafa;}
.dashboard-markdown p:last-child {color:#e3f4fd!important;}
.dashboard-markdown p {margin:0 0 8px; font-size:14px;line-height:1.55;}
.dashboard-markdown a,.dashboard-markdown strong {display:inline-block;padding:5px 12px;margin-right:6px;border-radius:6px;font-size:13px;font-weight:600;}
.dashboard-markdown a {color:#f4f9ff!important;background:#23455e;}
.dashboard-markdown a:hover {background:#286886;}
.dashboard-markdown strong {background:#78e3cc;color:#12344a;}
.dashboard-component-chart-holder table th {background:#f2f6fa;color:#294962;}
"""


def uid(key):
    return uuid5(NAMESPACE_URL, "banking-data-platform/superset/" + key)


def metric(spec):
    label, sql, _ = spec
    return {
        "expressionType": "SQL",
        "sqlExpression": sql,
        "label": label,
        "hasCustomLabel": True,
        "optionName": "metric_" + uid(sql).hex,
    }


def form(index, spec, dataset, chart):
    if index < 4:
        kind, title, col, measures = "kpi", spec[0], None, [spec]
    else:
        kind, title, col, measures = spec[:4]
    viz = {
        "kpi": "big_number_total",
        "bar": "echarts_timeseries_bar",
        "pie": "pie",
        "line": "echarts_timeseries_line",
        "table": "table",
    }[kind]
    m = metric(measures[0])
    fmt = measures[0][2]
    data = dict(
        viz_type=viz,
        datasource=f"{dataset.id}__table",
        slice_id=chart.id,
        adhoc_filters=[],
        time_range="No filter",
        color_scheme="supersetColors",
        row_limit=1000,
        extra_form_data={},
        dashboards=[],
    )
    if kind == "kpi":
        data.update(metric=m, y_axis_format=fmt, header_font_size=0.45)
    elif kind == "pie":
        data.update(
            metric=m,
            groupby=[col],
            donut=True,
            innerRadius=58,
            outerRadius=80,
            show_labels=True,
            label_type="percent",
            show_legend=True,
            legendType="scroll",
            legendOrientation="bottom",
            number_format=fmt,
            sort_by_metric=True,
        )
    elif kind == "table":
        data.update(
            query_mode="aggregate",
            groupby=[col],
            metrics=list(map(metric, measures)),
            order_by_cols=[],
            orderby=[[m, False]],
            order_desc=True,
            include_search=True,
            page_length=7,
            show_cell_bars=False,
            column_config={name: {"d3NumberFormat": form} for name, _, form in measures},
            table_timestamp_format="%d/%m/%Y",
            row_limit=500,
        )
    else:
        data.update(
            x_axis=col,
            metrics=[m],
            groupby=[],
            show_legend=False,
            y_axis_format=fmt,
            show_value=False,
            x_axis_label_rotation=0,
            rich_tooltip=True,
            truncateYAxis=False,
            showTooltip=True,
        )
        if kind == "line":
            data.update(
                granularity_sqla=col,
                time_grain_sqla=spec[4],
                x_axis_time_format="%m/%Y",
                markerEnabled=col != "cohort",
                markerSize=5,
                area=True,
                opacity=0.14,
                zoomable=True,
            )
        else:
            data.update(
                row_limit=spec[4],
                order_desc=True,
                timeseries_limit_metric=m,
                x_axis_sort="sum",
                x_axis_sort_asc=False,
                orientation="horizontal",
                y_axis_format=fmt if "%" in fmt else "SMART_NUMBER",
            )
    chart.viz_type = viz
    chart.slice_name = title
    chart.params = json.dumps(data, ensure_ascii=False)
    chart.query_context = None


def layout(page, pages, charts):
    nodes = {"DASHBOARD_VERSION_KEY": "v2"}

    def add(key, kind, parents, **meta):
        nodes[key] = dict(id=key, type=kind, parents=parents, children=[], meta=meta)
        if parents:
            nodes[parents[-1]]["children"].append(key)

    add("ROOT_ID", "ROOT", [])
    add("HEADER_ID", "HEADER", [], text=page["title"])
    add("GRID_ID", "GRID", ["ROOT_ID"])
    path = ["ROOT_ID", "GRID_ID"]
    links = " ".join(
        "**" + p["label"] + "**" if p == page else f"[{p['label']}](/superset/dashboard/{p['slug']}/)" for p in pages
    )
    add("ROW-nav", "ROW", path, background="BACKGROUND_TRANSPARENT")
    add(
        "MARKDOWN-nav",
        "MARKDOWN",
        path + ["ROW-nav"],
        width=12,
        height=13,
        code=links + "\n\n" + escape(page["caption"]),
    )
    for row, widths in enumerate([[3, 3, 3, 3], [7, 5], [5, 7]]):
        rid = f"ROW-{row}"
        add(rid, "ROW", path, background="BACKGROUND_TRANSPARENT")
        for n, width in enumerate(widths):
            chart = charts[[0, 4, 6][row] + n]
            add(
                f"CHART-{chart.id}",
                "CHART",
                path + [rid],
                chartId=chart.id,
                sliceName=chart.slice_name,
                width=width,
                height=[18, 41, 45][row],
                uuid=str(chart.uuid),
            )
    return nodes


def filters(page, dataset):
    result = []
    for col in [*page["filters"], "snapshot_day"]:
        result.append(
            dict(
                id="NATIVE_FILTER-" + uid(page["slug"] + col).hex[:10],
                name=LABEL[col],
                filterType="filter_select",
                type="NATIVE_FILTER",
                targets=[{"datasetId": dataset.id, "column": {"name": col}}],
                defaultDataMask={"extraFormData": {}, "filterState": {}, "ownState": {}},
                controlValues={
                    "multiSelect": col != "snapshot_day",
                    "defaultToFirstItem": col == "snapshot_day",
                    "enableEmptyFilter": False,
                    "searchAllOptions": True,
                },
                cascadeParentIds=[],
                scope={"rootPath": ["ROOT_ID"], "excluded": []},
            )
        )
    if "business_day" in page["dates"]:
        result.append(
            dict(
                id="NATIVE_FILTER-" + uid(page["slug"] + "/date").hex[:10],
                name="Thời gian giao dịch",
                filterType="filter_time",
                type="NATIVE_FILTER",
                targets=[{}],
                controlValues={},
                cascadeParentIds=[],
                scope={"rootPath": ["ROOT_ID"], "excluded": []},
                defaultDataMask={
                    "extraFormData": {"time_range": "No filter"},
                    "filterState": {"value": "No filter"},
                    "ownState": {},
                },
            )
        )
    return result


def provision(pages):
    from flask import g
    from superset.connectors.sqla.models import SqlaTable, TableColumn
    from superset.extensions import db, security_manager
    from superset.models import core
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    admin = security_manager.find_user(username="admin")
    g.user = admin
    session = db.session
    database = session.query(core.Database).filter_by(database_name="Trino (Lakehouse)").one()
    pages.sort(key=lambda p: ORDER.index(p["slug"]))
    datasets = {}
    for page in pages:
        slug = page["slug"]
        dash = session.query(Dashboard).filter_by(slug=slug).one_or_none()
        if dash and str(dash.uuid) != str(uid(slug)):
            raise ValueError(f"Dashboard outside managed collection: {slug}")
        if not dash:
            dash = Dashboard(uuid=uid(slug), slug=slug, owners=[admin])
            session.add(dash)
        dash.dashboard_title = page["title"]
        dash.published = True
        dash.css = CSS
        source = page["source"]
        if source not in datasets:
            key = uid("dataset/" + source)
            dataset = session.query(SqlaTable).filter_by(uuid=key).one_or_none()
            if not dataset:
                dataset = SqlaTable(
                    uuid=key, database=database, schema="serving", table_name="bi_" + source, owners=[admin]
                )
                session.add(dataset)
            dataset.sql = page["sql"]
            existing = {c.column_name: c for c in dataset.columns}
            cols = []
            for kind, names in [
                ("VARCHAR", page["fields"] + " snapshot_day"),
                ("DOUBLE", page["nums"]),
                ("DATE", page["dates"]),
            ]:
                for name in names.split():
                    col = existing.get(name) or TableColumn(column_name=name)
                    col.type = kind
                    col.is_dttm = kind == "DATE"
                    col.groupby = True
                    col.filterable = True
                    col.verbose_name = LABEL.get(name)
                    cols.append(col)
            dataset.columns = cols
            dataset.main_dttm_col = page["dates"].split()[0]
            session.flush()
            datasets[source] = dataset
        dataset = datasets[source]
        charts = []
        for i, spec in enumerate(page["charts"]):
            key = uid(slug + "/" + str(i))
            chart = session.query(Slice).filter_by(uuid=key).one_or_none()
            if not chart:
                chart = Slice(
                    uuid=key, owners=[admin], slice_name=spec[0], datasource_id=dataset.id, datasource_type="table"
                )
                session.add(chart)
                session.flush()
            chart.datasource_id = dataset.id
            chart.datasource_type = "table"
            form(i, spec, dataset, chart)
            charts.append(chart)
        dash.slices = charts
        dash.position_json = json.dumps(layout(page, pages, charts), ensure_ascii=False)
        dash.json_metadata = json.dumps(
            {
                "native_filter_configuration": filters(page, dataset),
                "color_scheme": "supersetColors",
                "cross_filters_enabled": False,
                "refresh_frequency": 0,
                "label_colors": {
                    "Khách hàng": "#198982",
                    "AUM · tỷ ₫": "#127990",
                    "Gian lận": "#d85445",
                    "Giao dịch": "#147d99",
                    "Ghi có": "#11968d",
                    "Ghi nợ": "#344e85",
                    "LOW": "#0c938b",
                    "MEDIUM": "#eeac4d",
                    "HIGH": "#d25453",
                    "VIP": "#E7A437",
                    "RETAIL": "#0A8793",
                    "PRIORITY": "#394F91",
                    "OVERDUE": "#D55E52",
                    "ACTIVE": "#008D83",
                },
            },
            ensure_ascii=False,
        )
        session.flush()
        print(f"Ready {slug}: {len(charts)} charts")
    session.commit()
    reporting_roles()


SCOPES = {
    "branch_br030": ("mart_customer_360_current", "primary_branch_code = 'BR030'"),
    "branch_br090": ("mart_customer_360_current", "primary_branch_code = 'BR090'"),
    "risk_review": ("fraud_risk_txn_current", "risk_band IN ('2 · Cao', '3 · Rất cao')"),
}


def reporting_roles(verify=False):
    """Grant dataset access only. Pair one managed role with Gamma, never SQL Lab."""
    from types import SimpleNamespace

    from flask import g
    from superset.connectors.sqla.models import RowLevelSecurityFilter, SqlaTable
    from superset.extensions import db
    from superset.extensions import security_manager as sm

    session = db.session
    g.user = sm.find_user(username="admin")
    gamma = sm.find_role("Gamma")
    for name, (source, clause) in SCOPES.items():
        dataset = session.query(SqlaTable).filter_by(uuid=uid("dataset/" + source)).one()
        permission = sm.find_permission_view_menu("datasource_access", dataset.perm)
        if not permission or not gamma:
            raise RuntimeError("Missing datasource permission or Gamma")
        role = sm.find_role(name)
        label = "banking/" + name
        policy = session.query(RowLevelSecurityFilter).filter_by(name=label).one_or_none()
        if not verify:
            role = role or sm.add_role(name)
            role.permissions = [permission]
            if not policy:
                policy = RowLevelSecurityFilter(name=label)
                session.add(policy)
            policy.filter_type = "Regular"
            policy.group_key = None
            policy.clause = clause
            policy.roles = [role]
            policy.tables = [dataset]
            session.commit()
            continue

        if not role or role.permissions != [permission] or not policy or policy.clause != clause:
            raise RuntimeError("Reporting role drift: " + name)
        # Exercise the actual Superset query builder and Trino connection without creating test logins.
        g.user = SimpleNamespace(id=-1, username=name, roles=[gamma, role], is_anonymous=False, is_authenticated=True)
        if not sm.can_access_datasource(dataset) or not sm.get_rls_filters(dataset):
            raise RuntimeError("Missing dataset or row policy: " + name)
        for other in {item[0] for item in SCOPES.values()}:
            if other != source:
                blocked = session.query(SqlaTable).filter_by(uuid=uid("dataset/" + other)).one()
                if sm.can_access_datasource(blocked):
                    raise RuntimeError("Unexpected dataset access: " + name)
        dimension = "risk_band" if name == "risk_review" else "primary_branch_code"
        result = dataset.query(
            {
                "is_timeseries": False,
                "filter": [],
                "columns": [dimension],
                "metrics": [{"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "rows_seen"}],
                "row_limit": 200,
            }
        )
        if result.error_message or result.df.empty:
            raise RuntimeError(str(result.error_message or "Empty Superset result"))
        counts = {str(key): int(count) for key, count in result.df.itertuples(index=False, name=None)}
        print("SCOPE", name, json.dumps(counts), flush=True)


def import_dashboards():
    from superset.app import create_app

    app = create_app()
    with app.app_context():
        contents = {}
        pages = []
        for path in sorted(glob.glob(os.path.join(DASHBOARDS_DIR, "*.json"))):
            with open(path, encoding="utf-8") as stream:
                page = json.load(stream)
            if page.get("version") == 1 and page.get("source"):
                pages.append(page)
            elif "datasources" in page:
                contents[os.path.basename(path)] = json.dumps(page)
            else:
                raise ValueError(f"Files are not Superset export bundles (missing datasources): {path}")
        if not contents and not pages:
            raise ValueError("No dashboard definitions")
        if pages:
            provision(pages)
        if contents:
            from superset.commands.dashboard.importers.dispatcher import ImportDashboardsCommand

            ImportDashboardsCommand(contents).run()


if __name__ == "__main__":
    import sys

    if sys.argv[1:] in (["--check-roles"], ["--apply-roles"]):
        from superset.app import create_app

        with create_app().test_request_context("/"):
            reporting_roles(verify=sys.argv[1] == "--check-roles")
    else:
        import_dashboards()
