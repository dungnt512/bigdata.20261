"""Opt-in real Spark/Iceberg integration tests: RUN_SPARK_TESTS=1."""
import json
import os
from pathlib import Path
import tempfile
import unittest


@unittest.skipUnless(os.environ.get("RUN_SPARK_TESTS") == "1", "Set RUN_SPARK_TESTS=1 with Spark/JDK17/Iceberg runtime")
class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.temp = tempfile.TemporaryDirectory()
        root = Path(cls.temp.name)
        cls.root = root
        (root / "eventlogs").mkdir()
        cls.spark = (SparkSession.builder.master("local[2]").appName("lake-integration")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.eventLog.enabled", "true")
                     .config("spark.eventLog.compress", "false")
                     .config("spark.eventLog.dir", (root / "eventlogs").as_uri())
                     .config("spark.jars", os.environ["ICEBERG_JAR"])
                     .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                     .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
                     .config("spark.sql.catalog.lake.type", "hadoop")
                     .config("spark.sql.catalog.lake.warehouse", (root / "warehouse").as_uri())
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        works = [json.loads(s) for s in Path("tests/fixtures/works.jsonl").read_text().splitlines()]
        # Enough baseline rows to execute a nonempty growth result without duplicate IDs.
        for year in (2023, 2024):
            for i in range(100):
                works.append({"id": f"W{year}{i+100}", "publication_year": year,
                              "primary_topic": {"id": "T1"}, "cited_by_count": 0})
        works.append("{broken")
        works.extend([{"id": "W9998"}, {"id": "W9999", "publication_year": 2200}])
        works.append({"id": "W2", "publication_year": 2024, "updated_date": "2025-01-01", "cited_by_count": 999})
        entities = {
            "works": works,
            "authors": [{"id": f"A{i}", "display_name": f"Author {i}"} for i in (1, 2, 3)],
            "institutions": [{"id": "I1", "country_code": "VN"}, {"id": "I2", "country_code": "US"}],
            "topics": [{"id": f"T{i}", "field": {"id": "https://openalex.org/fields/17", "display_name": "Computer Science"}} for i in (1, 2)],
        }
        paths = {}
        inventory = []
        import hashlib
        for name, rows in entities.items():
            path = root / (name + ".jsonl")
            path.write_text("\n".join(r if isinstance(r, str) else json.dumps(r) for r in rows), encoding="utf-8")
            paths[name] = [path.as_uri()]
            inventory.append({"entity": name, "uri": path.as_uri(), "size": path.stat().st_size,
                              "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        cls.manifest = {"snapshot": "synthetic-test-only", "entities": paths, "objects": inventory}

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        if os.environ.get("EVIDENCE_DIR"):
            from experiments.event_metrics import extract
            metrics = []
            for path in (cls.root / "eventlogs").glob("local-*"):
                with path.open(encoding="utf-8") as stream:
                    metrics.extend(extract(json.loads(line) for line in stream if line.strip()))
            assert metrics and any(m["shuffle_read_bytes"] is not None for m in metrics)
            Path(os.environ["EVIDENCE_DIR"]).mkdir(parents=True, exist_ok=True)
            (Path(os.environ["EVIDENCE_DIR"]) / "event-metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        cls.temp.cleanup()

    def test_publish_replay_quarantine_gold_and_failed_gate(self):
        from pipeline import pipeline
        report = pipeline(self.spark, self.manifest, "fixture_a", "test", max_reject=0.02)
        self.assertEqual(report["status"], "published")
        compaction = report["compaction"]
        self.assertLessEqual(compaction["files_after"], compaction["files_before"])
        for name, table in compaction["tables"].items():
            self.assertNotIn("error", table, name)
            self.assertEqual(table["after"]["records"], table["before"]["records"], name)
        self.assertNotIn("quarantine_works", compaction["tables"])
        self.assertEqual(report["entities"]["works"]["rejected"], 3)
        self.assertEqual(report["entities"]["works"]["deduplicated"], 2)
        self.assertEqual(report["entities"]["works"]["missing_publication_year"], 1)
        self.assertIsNone(self.spark.table("lake.run_fixture_a.works").where("work_id='W9998'").first().publication_year)
        self.assertEqual(self.spark.table("lake.run_fixture_a.gold_01_publications").where("publication_year IS NULL").count(), 0)
        self.assertEqual(self.spark.table("lake.run_fixture_a.works").where("work_id='W2'").first().cited_by_count, 0)
        self.assertEqual(report["citation_closure"], 0.5)
        self.assertEqual(self.spark.table("lake.run_fixture_a.quarantine_works").count(), 3)
        self.assertEqual(self.spark.table("lake.run_fixture_a.gold_04_collaboration").first().shared_works, 1)
        self.assertGreater(self.spark.table("lake.run_fixture_a.gold_06_topic_growth").count(), 0)
        from experiments.benchmark import run, salted_join
        left = self.spark.createDataFrame([("W1", "I1"), ("W2", "I1"), ("W2", "I1"), ("W3", None)], "work_id STRING,institution_id STRING")
        right = self.spark.createDataFrame([("I1", "VN"), ("I1", "US"), (None, "XX")], "institution_id STRING,country_code STRING")
        plain = left.join(right, "institution_id")
        salted = salted_join(left, right, "institution_id", 4, ["I1"])
        self.assertEqual(plain.exceptAll(salted).count()+salted.exceptAll(plain).count(), 0)
        evidence = Path(os.environ.get("EVIDENCE_DIR", str(self.root / "evidence")))
        digests = []
        for variant in ("smj", "bhj", "shj", "aqe", "salt"):
            results = run(self.spark, "run_fixture_a", variant, 100, evidence, variant, repeats=1)
            digests.append(results[0]["digest"])
        self.assertEqual(len(set(digests)), 1)
        for layout in ("none", "year", "bucket"):
            results = run(self.spark, "run_fixture_a", "smj", 100, evidence, "layout_"+layout, repeats=1, layout=layout)
            self.assertEqual(results[0]["digest"], digests[0])
        collaboration = []
        for variant in ("smj", "repartition"):
            records = run(self.spark, "run_fixture_a", variant, 100, evidence, "collab_"+variant,
                          repeats=1, workload="collaboration")
            collaboration.append(records[0]['digest'])
        self.assertEqual(len(set(collaboration)), 1)
        with self.assertRaises(ValueError):
            run(self.spark, "run_fixture_a", "bhj", 100, evidence, "invalid_bhj", workload="collaboration")
        (evidence / "pipeline-report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        without_authors = {**self.manifest, 'entities':{k:v for k,v in self.manifest['entities'].items() if k!='authors'},
                           'objects':[o for o in self.manifest['objects'] if o['entity']!='authors']}
        report_b = pipeline(self.spark, without_authors, "fixture_b", "test", max_reject=0.02)
        self.assertNotIn('authors', report_b['coverage'])
        self.assertFalse(self.spark.catalog.tableExists('lake.run_fixture_b.authors'))
        self.assertEqual(report_b['gold_mismatches'], 0)
        for name in ("works", "work_authors", "gold_04_collaboration"):
            a = self.spark.table("lake.run_fixture_a." + name)
            b = self.spark.table("lake.run_fixture_b." + name)
            self.assertEqual(a.exceptAll(b).count() + b.exceptAll(a).count(), 0)
        with self.assertRaises(ValueError):
            pipeline(self.spark, self.manifest, "fixture_bad", "test", max_reject=0)
        self.assertEqual(self.spark.table("lake.control.publications").where("run_id='fixture_bad'").count(), 0)
        self.assertEqual(self.spark.table("lake.control.publications").count(), 2)
        wrong_sql = self.root/'wrong_sql'
        wrong_sql.mkdir()
        for sql in Path('analytics/sql').glob('*.sql'):
            query = sql.read_text(encoding='utf-8')
            if sql.name == '04_collaboration.sql':
                query = query.replace('COUNT(*) AS shared_works', '2 * COUNT(*) AS shared_works')
            (wrong_sql/sql.name).write_text(query,encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'Gold violates'):
            pipeline(self.spark, without_authors, 'fixture_bad_gold', 'test', max_reject=0.02, sql_dir=wrong_sql)
        self.assertEqual(self.spark.table('lake.control.publications').where("run_id='fixture_bad_gold'").count(),0)
        with self.assertRaises(Exception):
            pipeline(self.spark, self.manifest, "fixture_a", "test")


if __name__ == "__main__":
    unittest.main()
