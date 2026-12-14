"""PageRank oracle checks (always) and Spark graph analytics (RUN_SPARK_TESTS=1)."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from analytics.graph import reference_pagerank

# Node 5 has no out-edge (dangling); weights are unequal on purpose.
EDGES = [(1, 2, 1.0), (2, 3, 1.0), (3, 1, 1.0), (3, 4, 2.0), (4, 2, 0.5)]
NODES = [1, 2, 3, 4, 5]


class ReferencePageRankTests(unittest.TestCase):
    def test_mass_conserved_with_dangling_node(self):
        rank = reference_pagerank(EDGES, NODES)
        self.assertAlmostEqual(sum(rank.values()), 1.0, places=12)
        self.assertEqual(max(rank, key=rank.get), 2)  # receives from 1 and 4
        self.assertEqual(min(rank, key=rank.get), 5)  # nobody links to 5

    def test_uniform_on_cycle_and_without_edges(self):
        for value in reference_pagerank([(1, 2, 1.0), (2, 3, 1.0), (3, 1, 1.0)], [1, 2, 3]).values():
            self.assertAlmostEqual(value, 1 / 3, places=12)
        for value in reference_pagerank([], [1, 2, 3, 4]).values():
            self.assertAlmostEqual(value, 0.25, places=12)


@unittest.skipUnless(os.environ.get("RUN_SPARK_TESTS") == "1", "Set RUN_SPARK_TESTS=1 with Spark/JDK17/Iceberg runtime")
class SparkGraphTests(unittest.TestCase):
    SCHEMA = "run_graph_fixture"

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.temp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temp.name)
        builder = (SparkSession.builder.master("local[2]").appName("graph-tests")
                   .config("spark.sql.shuffle.partitions", "4")
                   .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                   .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
                   .config("spark.sql.catalog.lake.type", "hadoop")
                   .config("spark.sql.catalog.lake.warehouse", (cls.root / "warehouse").as_uri()))
        if os.environ.get("ICEBERG_JAR"):
            builder = builder.config("spark.jars", os.environ["ICEBERG_JAR"])
        cls.spark = builder.getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.spark.sparkContext.setCheckpointDir((cls.root / "checkpoints").as_uri())
        cls._fixture()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temp.cleanup()

    @classmethod
    def _fixture(cls):
        spark, ns = cls.spark, "lake." + cls.SCHEMA
        spark.sql(f"CREATE NAMESPACE {ns}")
        affiliations = {"W1": ["I1", "I2"], "W2": ["I1", "I2", "I3"], "W3": ["I2", "I3"],
                        "W4": ["I4"], "W5": ["I1", "I4", "I5"], "W6": []}
        rows = {
            "works": ([(w, "Title " + w, 2023 + i % 2, i, "T1") for i, w in enumerate(sorted(affiliations))],
                      "work_id STRING, title STRING, publication_year INT, cited_by_count INT, primary_topic_id STRING"),
            "work_author_institutions": ([(w, "A" + i[1:], i) for w, inst in affiliations.items() for i in inst],
                                         "work_id STRING, author_id STRING, institution_id STRING"),
            "institutions": ([("I1", "Hanoi University", "VN"), ("I2", "MIT", "US"), ("I3", "Stanford", "US"),
                              ("I4", "Sorbonne", "FR"), ("I5", "Unknown Lab", None)],
                             "institution_id STRING, display_name STRING, country_code STRING"),
            "topics": ([("T1", "Graph mining", "F17", "Computer Science")],
                       "topic_id STRING, display_name STRING, field_id STRING, field_name STRING"),
            # W1->W1 is a self-citation; W99 lies outside the subset.
            "work_references": ([("W2", "W1"), ("W3", "W1"), ("W3", "W2"), ("W4", "W99"), ("W5", "W1"),
                                 ("W5", "W99"), ("W6", "W5"), ("W1", "W1")],
                                "work_id STRING, referenced_work_id STRING"),
        }
        for name, (data, schema) in rows.items():
            frame = spark.createDataFrame(data, schema)
            frame.writeTo(f"{ns}.{name}").using("iceberg").create()
            frame.createOrReplaceTempView(name)
        sql = Path("analytics/sql/04_collaboration.sql").read_text(encoding="utf-8")
        spark.sql(sql).writeTo(ns + ".gold_04_collaboration").using("iceberg").create()
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.control")
        spark.sql("CREATE TABLE lake.control.publications (schema_name STRING, run_id STRING) USING iceberg")
        spark.sql(f"INSERT INTO lake.control.publications VALUES ('{cls.SCHEMA}', 'graph_fixture')")

    def frames(self):
        edges = self.spark.createDataFrame(EDGES, "src LONG, dst LONG, weight DOUBLE")
        nodes = self.spark.createDataFrame([(v,) for v in NODES], "id LONG")
        return edges, nodes

    def test_numeric_ids(self):
        from pyspark.sql import functions as F
        from analytics.graph import numeric_id, typed_id
        frame = self.spark.createDataFrame([("I27837315",), ("https://openalex.org/I1",), ("I0",), ("W5",), (None,)], "v STRING")
        values = [r.n for r in frame.select(numeric_id(F.col("v"), "I").alias("n")).collect()]
        self.assertEqual(values, [27837315, None, None, None, None])
        self.assertEqual(frame.limit(1).select(typed_id(numeric_id(F.col("v"), "I"), "I").alias("t")).first().t, "I27837315")

    def test_matches_oracle_in_every_checkpoint_mode(self):
        from analytics.graph import pagerank
        iterations = 5
        expected = reference_pagerank(EDGES, NODES, iterations=iterations, tol=0)
        histories = {}
        for mode in ("none", "local", "reliable"):
            edges, nodes = self.frames()
            ranks, history, summary = pagerank(self.spark, edges, nodes, "t_" + mode, max_iter=iterations,
                                               tol=0, checkpoint=mode, every=2, partitions=4)
            got = {r.id: r.rank for r in ranks.collect()}
            self.assertEqual(set(got), set(NODES))
            for node in NODES:
                self.assertAlmostEqual(got[node], expected[node], places=9, msg=(mode, node))
            self.assertEqual((summary["nodes"], summary["edges"], summary["dangling_nodes"]), (5, 5, 1))
            self.assertEqual(len(history), iterations)
            self.assertTrue(summary["iteration_plan"])
            histories[mode] = history
        plain = [h["plan_leaves"] for h in histories["none"]]
        self.assertGreaterEqual(plain[-1], 8 * plain[0])  # lineage doubles without truncation
        for mode in ("local", "reliable"):
            for record in histories[mode]:
                self.assertEqual(record["checkpointed"], record["iteration"] % 2 == 0)
                if record["checkpointed"]:
                    self.assertEqual(record["plan_leaves"], 1)  # plan restarts from the checkpoint
            self.assertLess(max(h["plan_leaves"] for h in histories[mode]), plain[-1])
        with self.assertRaises(ValueError):
            pagerank(self.spark, *self.frames(), "too_long", max_iter=11, checkpoint="none")

    def test_run_writes_derived_tables(self):
        from analytics import graph
        out = self.root / "evidence"
        ns = "lake." + self.SCHEMA
        rank_table = ns + ".graph_institution_rank"
        real_save, real_write = graph.save, graph.write_outputs

        def interrupted_save(spark, frame, table, output_id):
            if table.endswith(".graph_top_links"):
                raise RuntimeError("interrupted graph write")
            real_save(spark, frame, table, output_id)

        def verify_resume(*args):
            with patch.object(graph, "save", side_effect=interrupted_save):
                with self.assertRaisesRegex(RuntimeError, "interrupted graph write"):
                    real_write(*args)
            self.assertFalse(self.spark.catalog.tableExists("lake.control.derived"))
            snapshot = self.spark.table(rank_table + ".snapshots").first().snapshot_id
            result = real_write(*args)
            self.assertEqual(real_write(*args), result)
            self.assertEqual(self.spark.table(rank_table + ".snapshots").first().snapshot_id, snapshot)
            with self.assertRaisesRegex(ValueError, "different graph inputs or settings"):
                real_save(self.spark, self.spark.table(rank_table), rank_table, "different")
            return result

        with patch.object(graph, "write_outputs", side_effect=verify_resume):
            report = graph.run(self.spark, self.SCHEMA, "all", "gt", str(out), checkpoint="reliable", every=2,
                               max_iter=15, tol=1e-10, checkpoint_dir=(self.root / "ckpt").as_uri(),
                               citation_scope="open", write=True, code_version="test", top_citations=10, partitions=4)
        collab = report["collaboration"]
        self.assertEqual((collab["nodes"], collab["edges"]), (5, 12))  # 6 unordered pairs, both directions
        pairs = {("I1", "I2"): 2, ("I1", "I3"): 1, ("I2", "I3"): 2, ("I1", "I4"): 1, ("I1", "I5"): 1, ("I4", "I5"): 1}
        edges = [(int(a[1:]), int(b[1:]), float(w)) for (a, b), w in pairs.items()]
        edges += [(b, a, w) for a, b, w in edges]
        expected = reference_pagerank(edges, [1, 2, 3, 4, 5], iterations=collab["iterations"], tol=0)
        for entry in collab["top10"]:
            self.assertAlmostEqual(entry["rank"], expected[entry["id"]], places=9)
        ranked = {r.institution_id: r for r in self.spark.table(ns + ".graph_institution_rank").collect()}
        self.assertAlmostEqual(sum(r.pagerank for r in ranked.values()), 1.0, places=9)
        self.assertEqual((ranked["I1"].partners, ranked["I1"].weighted_degree, ranked["I1"].works), (4, 5, 3))
        self.assertEqual(ranked["I1"].rank_position, 1)
        names = {r.source for r in self.spark.table(ns + ".graph_top_links").collect()}
        self.assertIn("Hanoi University (VN)", names)
        self.assertEqual(self.spark.table(ns + ".graph_top_links").count(), 6)
        countries = {(r.country_a, r.country_b): r.shared_works for r in self.spark.table(ns + ".graph_country_links").collect()}
        self.assertEqual(countries, {("US", "VN"): 2, ("VN", "US"): 2, ("FR", "VN"): 1, ("VN", "FR"): 1})
        cite = {r.work_id: r for r in self.spark.table(ns + ".graph_citation_rank").collect()}
        self.assertEqual(report["citation"]["nodes"], 7)  # W1..W6 plus external W99
        self.assertEqual(report["citation"]["edges"], 7)  # self-citation dropped
        self.assertFalse(cite["W99"].in_subset)
        self.assertIsNone(cite["W99"].title)
        self.assertEqual((cite["W1"].subset_citations, cite["W1"].in_subset, cite["W1"].scope), (3, True, "open"))
        self.assertEqual(cite["W1"].rank_position, 1)
        derived = self.spark.table("lake.control.derived").where(f"schema_name = '{self.SCHEMA}'").count()
        self.assertEqual(derived, 4)
        lines = (out / "gt.jsonl").read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), collab["iterations"] + report["citation"]["iterations"])
        self.assertTrue(all(json.loads(line)["checkpoint_mode"] == "reliable" for line in lines))
        self.assertTrue((out / "gt_collaboration.plan.txt").exists() and (out / "gt.summary.json").exists())
        with self.assertRaises(ValueError):
            graph.run(self.spark, "run_unpublished", "all", "x", str(out), checkpoint="local")
        with self.assertRaises(ValueError):
            graph.run(self.spark, self.SCHEMA, "all", "y", str(out), checkpoint="reliable", checkpoint_dir=None)


if __name__ == "__main__":
    unittest.main()
