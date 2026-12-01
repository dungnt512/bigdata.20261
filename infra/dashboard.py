"""Run INSIDE the Superset 4.1.2 image, after metadata DB init.

Create versioned datasets and a table-based dashboard without overriding edits.
Visual types can then be refined using the supplied dashboard specification.
"""
import argparse
import json
from pathlib import Path
import re


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", required=True)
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
    engine.dispose()
    spec = json.loads(Path("/app/analytics/dashboard.json").read_text(encoding="utf-8"))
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
        charts = []
        position = {"ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
                    "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]}}
        for i, item in enumerate(spec["datasets"]):
            dataset = SqlaTable(table_name=item["table"], schema=args.schema, database=database, owners=[owner])
            db.session.add(dataset)
            db.session.flush()
            dataset.fetch_metadata()
            chart = Slice(slice_name=item["title"], viz_type="table", datasource_id=dataset.id,
                          datasource_type="table", owners=[owner],
                          params=json.dumps({"query_mode": "raw", "all_columns": [c.column_name for c in dataset.columns],
                                             "row_limit": 1000, "order_by_cols": []}))
            db.session.add(chart)
            db.session.flush()
            charts.append(chart)
            row_id, chart_id = "ROW-"+str(i), "CHART-"+str(i)
            position["GRID_ID"]["children"].append(row_id)
            position[row_id] = {"id": row_id, "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"],
                                "children": [chart_id], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            position[chart_id] = {"id": chart_id, "type": "CHART", "parents": ["ROOT_ID", "GRID_ID", row_id],
                                  "children": [], "meta": {"chartId": chart.id, "width": 12, "height": 40, "sliceName": item["title"]}}
        dashboard = Dashboard(dashboard_title=spec["title"]+" / "+args.schema, slug=slug,
                              published=True, owners=[owner], slices=charts, position_json=json.dumps(position),
                              json_metadata=json.dumps({"refresh_frequency": 0}))
        db.session.add(dashboard)
        db.session.commit()
        print("Created dashboard /superset/dashboard/"+slug+"/")


if __name__ == "__main__":
    main()
