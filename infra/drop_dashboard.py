"""Run INSIDE the Superset pod. Remove one generated dashboard so infra/dashboard.py can rebuild it.

Deletes the dashboard with slug openalex-<schema>, its charts, their datasets and the
OpenAlex_<schema> database connection, only if none of them is shared with anything else.
Dry run by default; pass --execute to delete.
"""
import argparse
import json
import re


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", required=True)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"run_[a-z][a-z0-9_]{0,47}", args.schema):
        raise ValueError("Invalid schema")
    from superset.app import create_app
    from superset import db
    app = create_app()
    with app.app_context():
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice
        from superset.models.core import Database
        from superset.connectors.sqla.models import SqlaTable
        dashboard = db.session.query(Dashboard).filter_by(slug="openalex-" + args.schema).one()
        slices = list(dashboard.slices)
        slice_ids = {s.id for s in slices}
        for s in slices:
            others = [d.id for d in s.dashboards if d.id != dashboard.id]
            if others:
                raise RuntimeError(f"Chart {s.id} is also on dashboards {others}")
        dataset_ids = {s.datasource_id for s in slices if s.datasource_type == "table"}
        datasets = db.session.query(SqlaTable).filter(SqlaTable.id.in_(dataset_ids)).all()
        outside = db.session.query(Slice).filter(Slice.datasource_id.in_(dataset_ids),
                                                 ~Slice.id.in_(slice_ids)).all()
        if outside:
            raise RuntimeError(f"Datasets used by other charts: {[c.id for c in outside]}")
        database = db.session.query(Database).filter_by(database_name="OpenAlex_" + args.schema).one()
        if {d.database_id for d in datasets} != {database.id}:
            raise RuntimeError("Datasets do not all belong to OpenAlex_" + args.schema)
        foreign = db.session.query(SqlaTable).filter(SqlaTable.database_id == database.id,
                                                     ~SqlaTable.id.in_(dataset_ids)).all()
        if foreign:
            raise RuntimeError(f"Database also serves datasets {[d.id for d in foreign]}")
        summary = {"dashboard": dashboard.id, "charts": sorted(slice_ids),
                   "datasets": sorted(d.id for d in datasets), "database": database.id,
                   "execute": args.execute}
        if args.execute:
            dashboard.slices = []
            db.session.delete(dashboard)
            for s in slices:
                db.session.delete(s)
            for d in datasets:
                db.session.delete(d)
            db.session.flush()
            db.session.delete(database)
            db.session.commit()
            summary["deleted"] = True
        print(json.dumps(summary))


if __name__ == "__main__":
    main()
