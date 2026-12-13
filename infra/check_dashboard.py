"""Superset server/API smoke; does not replace browser visual review."""
import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", required=True)
    parser.add_argument("--output", default="/tmp/dashboard-check.json")
    args = parser.parse_args()
    from superset.app import create_app
    from superset import db, security_manager
    app = create_app()
    with app.app_context():
        from superset.models.dashboard import Dashboard
        dashboard = db.session.query(Dashboard).filter_by(slug="openalex-"+args.schema).one()
        assert len(dashboard.slices) >= 7, len(dashboard.slices)
        client = app.test_client()
        with client.session_transaction() as session:
            session["_user_id"] = str(security_manager.find_user(username="student").id)
            session["_fresh"] = True
        response = client.get("/superset/dashboard/"+dashboard.slug+"/")
        assert response.status_code == 200, response.status_code
        token_response = client.get("/api/v1/security/csrf_token/")
        assert token_response.status_code == 200, token_response.data
        token = token_response.get_json()["result"]
        checked = []
        for chart in dashboard.slices:
            dataset = chart.datasource
            assert dataset.schema == args.schema and dataset.columns
            context = {"datasource": {"id": dataset.id, "type": "table"}, "force": True,
                       "queries": [{"columns": [c.column_name for c in dataset.columns], "metrics": [],
                                    "row_limit": 1000, "filters": [], "orderby": []}],
                       "result_format": "json", "result_type": "full",
                       "form_data": {"slice_id": chart.id, "viz_type": "table"}}
            result = client.post("/api/v1/chart/data", json=context, headers={"X-CSRFToken": token})
            assert result.status_code == 200, (dataset.table_name, result.status_code, result.data)
            payload = result.get_json()
            assert payload["result"][0].get("error") is None, payload
            checked.append(dataset.table_name)
        report = {"status": "passed", "schema": args.schema, "dashboard_http": 200,
                  "charts": len(dashboard.slices),
                  "viz_types": sorted({chart.viz_type for chart in dashboard.slices}),
                  "chart_data_queries": checked, "browser_visual_review": "pending"}
        exported = client.get(f"/api/v1/dashboard/export/?q=!({dashboard.id})")
        assert exported.status_code == 200, (exported.status_code, exported.data[:300])
        Path(args.output).with_name("dashboard-export.zip").write_bytes(exported.data)
        report["export_zip"] = "dashboard-export.zip"
        Path(args.output).write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps(report))


if __name__ == "__main__":
    main()
