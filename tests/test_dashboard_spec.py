import json
from pathlib import Path
import unittest
from infra.dashboard import adhoc_metric, chart_params, plan

SPEC = json.loads(Path("analytics/dashboard.json").read_text(encoding="utf-8"))
# Chart keys registered by Superset 4.1.2 (superset-frontend MainPreset.js) that this spec uses.
SUPPORTED = {"big_number_total", "echarts_timeseries_bar", "echarts_timeseries_line", "world_map",
             "graph_chart", "heatmap_v2", "table"}
ALL_TABLES = {"gold_01_publications", "gold_02_citations", "gold_04_collaboration", "gold_05_oa",
              "gold_06_topic_growth", "gold_07_country_field", "gold_08_international", "topics",
              "graph_institution_rank", "graph_top_links", "graph_country_links", "graph_citation_rank"}


class DashboardSpecTests(unittest.TestCase):
    def test_spec_is_consistent(self):
        charts = [c for row in SPEC["rows"] for c in row["charts"]]
        self.assertGreaterEqual(len(charts), 12)
        for chart in charts:
            self.assertIn(chart["viz_type"], SUPPORTED, chart["title"])
            self.assertIn(chart["dataset"], SPEC["datasets"], chart["title"])
            params = chart["params"]
            labels = {m["label"] for m in params.get("metrics", []) + [params.get("metric", {})] if "label" in m}
            if "x_axis_sort" in params:  # Superset sorts only by the x column or a metric label
                self.assertIn(params["x_axis_sort"], labels | {params["x_axis"]}, chart["title"])
            if chart["viz_type"] == "heatmap_v2":
                self.assertIsInstance(params["groupby"], str)  # single-valued control in 4.1.2
                for key in ("sort_x_axis", "sort_y_axis", "normalize_across"):
                    self.assertIn(key, params)
        for row in SPEC["rows"]:
            self.assertLessEqual(sum(c.get("width", 6) for c in row["charts"]), 12)
        for item in SPEC["datasets"].values():
            self.assertTrue(("table" in item) != ("sql" in item and "name" in item and "requires" in item))
            if "sql" in item:
                self.assertNotIn(";", item["sql"])  # Superset wraps virtual SQL in a subquery

    def test_ratio_metrics_are_not_rounded_by_trino(self):
        # Trino keeps the dividend's decimal scale: 1.0 * a / b rounds to one decimal place (0.52 -> 0.5).
        charts = [c for row in SPEC["rows"] for c in row["charts"]]
        for chart in charts:
            params = chart["params"]
            for metric in params.get("metrics", []) + [params.get("metric", {})]:
                sql = metric.get("sql", "") if isinstance(metric, dict) else ""
                if "/" in sql:
                    self.assertIn("DOUBLE", sql.upper(), chart["title"])

    def test_plan_skips_graph_charts_until_graph_tables_exist(self):
        _, rows, skipped = plan(SPEC, ALL_TABLES)
        self.assertEqual(skipped, [])
        self.assertEqual(sum(len(r["charts"]) for r in rows), sum(len(r["charts"]) for r in SPEC["rows"]))
        datasets, rows, skipped = plan(SPEC, {t for t in ALL_TABLES if not t.startswith("graph_")})
        built = {c["dataset"] for r in rows for c in r["charts"]}
        self.assertFalse(built & {"institution_rank", "top_links", "country_links", "citation_rank"})
        self.assertEqual({s["dataset"] for s in skipped}, {"institution_rank", "top_links", "country_links", "citation_rank"})
        self.assertIn("top_countries", datasets)

    def test_citation_rank_omits_ids_no_longer_on_openalex(self):
        # Ranks 1 and 7 resolve to no OpenAlex work (deleted or merged); the report and talk do not list them.
        item = SPEC["datasets"]["citation_rank"]
        self.assertEqual(item["requires"], ["graph_citation_rank"])
        for work_id in ("W4285719527", "W4288400169"):
            self.assertNotIn(work_id, item["sql"])

    def test_chart_params_build_adhoc_metrics_and_filters(self):
        chart = {"viz_type": "echarts_timeseries_bar", "dataset": "publications", "filters": ["publication_year >= 1990"],
                 "params": {"x_axis": "publication_year", "metrics": [{"sql": "SUM(publications)", "label": "Công trình"}]}}
        params = chart_params(chart, 7)
        self.assertEqual(params["datasource"], "7__table")
        self.assertEqual(params["metrics"][0]["expressionType"], "SQL")
        self.assertEqual(params["metrics"][0]["label"], "Công trình")
        self.assertEqual(params["adhoc_filters"][0]["sqlExpression"], "publication_year >= 1990")
        self.assertTrue(params["forceCategorical"])
        self.assertEqual(adhoc_metric("count"), "count")


if __name__ == "__main__":
    unittest.main()
