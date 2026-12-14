"""Run INSIDE the Superset 4.1.2 image, after metadata DB init.

Builds one dashboard per published schema from analytics/dashboard.json:
a Trino connection, physical and virtual (SQL) datasets, and typed charts
(KPI, bar/line, world map, force-directed graph, heatmap, tables) laid out
row by row. An existing dashboard is preserved, never overwritten. Charts whose
source tables are missing (for example before analytics/graph.py --write) are
skipped and reported instead of failing the whole dashboard.
"""
import argparse
import json
from pathlib import Path
import re
import uuid

SPEC = "/app/analytics/dashboard.json"
DEFAULTS = {
    "big_number_total": {"header_font_size": 0.4, "subheader_font_size": 0.15, "time_format": "smart_date"},
    "echarts_timeseries_bar": {"groupby": [], "row_limit": 10000, "order_desc": True, "orientation": "vertical",
                               "forceCategorical": True, "show_legend": False, "rich_tooltip": True,
                               "y_axis_format": "SMART_NUMBER", "truncateYAxis": False, "zoomable": False,
                               "color_scheme": "supersetColors", "show_value": False, "x_axis_title_margin": 15,
                               "y_axis_title_margin": 15, "y_axis_title_position": "Left"},
    "table": {"server_pagination": False, "show_cell_bars": True, "table_timestamp_format": "smart_date",
              "align_pn": False, "color_pn": True, "include_search": False, "percent_metrics": [],
              "metrics": [], "groupby": [], "allow_render_html": False},
}
DEFAULTS["echarts_timeseries_line"] = {**DEFAULTS["echarts_timeseries_bar"], "markerEnabled": True, "markerSize": 4}
DEFAULTS["echarts_timeseries_line"].pop("orientation")


def adhoc_metric(item):
    """{"sql", "label"} -> Superset adhoc SQL metric; other values unchanged."""
    if isinstance(item, dict) and "sql" in item:
        return {"expressionType": "SQL", "sqlExpression": item["sql"], "label": item["label"],
                "optionName": "metric_" + uuid.uuid5(uuid.NAMESPACE_URL, item["label"] + item["sql"]).hex[:12]}
    return item


def adhoc_filter(sql):
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE",
            "filterOptionName": "filter_" + uuid.uuid5(uuid.NAMESPACE_URL, sql).hex[:12]}


def chart_params(chart, dataset_id):
    params = {**DEFAULTS.get(chart["viz_type"], {}), **chart.get("params", {})}
    for key in ("metric", "secondary_metric"):
        if key in params:
            params[key] = adhoc_metric(params[key])
    if "metrics" in params:
        params["metrics"] = [adhoc_metric(m) for m in params["metrics"]]
    params["adhoc_filters"] = [adhoc_filter(f) for f in chart.get("filters", [])]
    params["viz_type"] = chart["viz_type"]
    params["datasource"] = f"{dataset_id}__table"
    return params


def plan(spec, tables):
    """Pure layout planning: which datasets/charts can be built from existing tables."""
    datasets, skipped = {}, []
    for key, item in spec["datasets"].items():
        needs = item.get("requires", [item.get("table")])
        missing = sorted(t for t in needs if t not in tables)
        if missing:
            skipped.append({"dataset": key, "missing_tables": missing})
        else:
            datasets[key] = item
    rows = []
    for row in spec["rows"]:
        charts = [c for c in row["charts"] if c["dataset"] in datasets]
        if charts:
            rows.append({**row, "charts": charts})
    for row in rows:
        if sum(c.get("width", 6) for c in row["charts"]) > 12:
            raise ValueError("Row wider than 12 grid columns")
    return datasets, rows, skipped


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", required=True)
    parser.add_argument("--spec", default=SPEC)
    args = parser.parse_args()
    if not re.fullmatch(r"run_[a-z][a-z0-9_]{0,47}", args.schema):
        raise ValueError("Invalid published schema")
    from sqlalchemy import create_engine, text
    from superset.app import create_app
    from superset import db, security_manager
    uri = "trino://student@trino:8080/iceberg/"+args.schema
    engine = create_engine(uri)
    with engine.connect() as connection:
        found = connection.execute(text("SELECT count(*) FROM iceberg.control.publications WHERE schema_name=:schema"), {"schema": args.schema}).scalar()
        if not found:
            raise ValueError("Schema not published")
        tables = {row[0] for row in connection.execute(
            text("SELECT table_name FROM iceberg.information_schema.tables WHERE table_schema=:schema"), {"schema": args.schema})}
        graph_tables = {table for table in tables if table.startswith("graph_")}
        if graph_tables:
            has_registry = connection.execute(text(
                "SELECT count(*) FROM iceberg.information_schema.tables "
                "WHERE table_schema='control' AND table_name='derived'")).scalar()
            published_graph_tables = {row[0] for row in connection.execute(
                text("SELECT table_name FROM iceberg.control.derived WHERE schema_name=:schema"),
                {"schema": args.schema})} if has_registry else set()
            tables.difference_update(graph_tables - published_graph_tables)
    engine.dispose()
    spec = json.loads(Path(args.spec).read_text(encoding="utf-8"))
    wanted, rows, skipped = plan(spec, tables)
    app = create_app()
    with app.app_context():
        from superset.models.core import Database
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.slice import Slice
        from superset.models.dashboard import Dashboard
        slug = "openalex-"+args.schema
        if db.session.query(Dashboard).filter_by(slug=slug).first():
            print("Dashboard already exists; preserving edits: "+slug)
            return
        owner = security_manager.find_user(username="student")
        if owner is None:
            raise ValueError("Create Superset student admin first")
        database = Database(database_name="OpenAlex_"+args.schema, sqlalchemy_uri=uri, expose_in_sqllab=True)
        db.session.add(database)
        db.session.flush()
        datasets = {}
        for key, item in wanted.items():
            if "sql" in item:
                dataset = SqlaTable(table_name=item["name"], schema=args.schema, database=database,
                                    sql=item["sql"], owners=[owner])
            else:
                dataset = SqlaTable(table_name=item["table"], schema=args.schema, database=database, owners=[owner])
            db.session.add(dataset)
            db.session.flush()
            dataset.fetch_metadata()
            datasets[key] = dataset
        position = {"DASHBOARD_VERSION_KEY": "v2",
                    "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
                    "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": ["ROW-intro"], "parents": ["ROOT_ID"]},
                    "ROW-intro": {"id": "ROW-intro", "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"],
                                  "children": ["MARKDOWN-intro"], "meta": {"background": "BACKGROUND_TRANSPARENT"}},
                    "MARKDOWN-intro": {"id": "MARKDOWN-intro", "type": "MARKDOWN", "children": [],
                                       "parents": ["ROOT_ID", "GRID_ID", "ROW-intro"],
                                       "meta": {"width": 12, "height": 14,
                                                "code": f"### {spec['title']} · `{args.schema}`\n\n{spec.get('intro', '')}"}}}
        charts = []
        for r, row in enumerate(rows):
            row_id = f"ROW-{r}"
            position["GRID_ID"]["children"].append(row_id)
            position[row_id] = {"id": row_id, "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"], "children": [],
                                "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            for c, item in enumerate(row["charts"]):
                dataset = datasets[item["dataset"]]
                chart = Slice(slice_name=item["title"], viz_type=item["viz_type"], datasource_id=dataset.id,
                              datasource_type="table", owners=[owner],
                              params=json.dumps(chart_params(item, dataset.id), ensure_ascii=False))
                db.session.add(chart)
                db.session.flush()
                charts.append(chart)
                chart_id = f"CHART-{r}-{c}"
                position[row_id]["children"].append(chart_id)
                position[chart_id] = {"id": chart_id, "type": "CHART", "parents": ["ROOT_ID", "GRID_ID", row_id],
                                      "children": [], "meta": {"chartId": chart.id, "width": item.get("width", 6),
                                                               "height": row.get("height", 50), "sliceName": item["title"]}}
        dashboard = Dashboard(dashboard_title=spec["title"]+" / "+args.schema, slug=slug,
                              published=True, owners=[owner], slices=charts, position_json=json.dumps(position, ensure_ascii=False),
                              json_metadata=json.dumps({"refresh_frequency": 0, "color_scheme": "supersetColors"}))
        db.session.add(dashboard)
        db.session.commit()
        print(json.dumps({"dashboard": "/superset/dashboard/"+slug+"/", "charts": len(charts),
                          "viz_types": sorted({c.viz_type for c in charts}), "skipped": skipped}, ensure_ascii=False))


if __name__ == "__main__":
    main()
