"""Join optimizer rules (always) and the tuning experiment on real Spark/Iceberg (RUN_SPARK_TESTS=1)."""
import contextlib
import io
import os
from pathlib import Path
import tempfile
import unittest

from experiments.optimizer import MB, TableStats, advise, bucket_count, join_strategy, parse_buckets

BUCKETED = (("work_id", 16),)


def table(name, rows, mb, files, buckets=()):
    return TableStats(name, rows, int(mb * MB), files, buckets)


class OptimizerRuleTests(unittest.TestCase):
    def test_parse_buckets_reads_only_bucket_transforms(self):
        self.assertEqual(parse_buckets(["bucket(16, work_id)", "publication_year", "Not partitioned"]),
                         (("work_id", 16),))

    def test_bucket_count_is_a_power_of_two_with_four_tasks_per_slot(self):
        self.assertEqual(bucket_count(4), 16)
        self.assertEqual(bucket_count(3), 16)
        self.assertEqual(bucket_count(1), 4)

    def test_co_bucketed_inputs_join_in_place(self):
        aff, works = table("aff", 7_000_000, 40, 16, BUCKETED), table("works", 2_000_000, 15, 16, BUCKETED)
        self.assertEqual(join_strategy(aff, works, "work_id")["strategy"], "storage_partitioned")
        other = table("works8", 2_000_000, 15, 8, (("work_id", 8),))
        self.assertEqual(join_strategy(aff, other, "work_id")["strategy"], "shuffle")  # bucket counts differ

    def test_small_dimension_is_broadcast_but_a_compact_large_table_is_not(self):
        decision = join_strategy(table("wai", 7_000_000, 46, 1), table("institutions", 143_000, 8, 2), "institution_id")
        self.assertEqual(decision["broadcast"], "institutions")
        # 2.2 million rows compress to 15 MB on disk but would build a large in-memory hash table.
        decision = join_strategy(table("aff", 7_000_000, 40, 16), table("works", 2_242_636, 15, 16), "work_id")
        self.assertEqual(decision["strategy"], "shuffle")

    def test_settings_for_a_shuffle_join(self):
        scanned = [table("wai", 7_000_000, 46, 1), table("works", 2_242_636, 120, 322)]
        result = advise([(scanned[0], scanned[1], "work_id")], scanned, slots=4, hot_key_share=0.049)
        conf = result["sql_conf"]
        self.assertEqual(conf["spark.sql.shuffle.partitions"], "16")  # 4 per slot beats 166 MB / 64 MB
        self.assertEqual(conf["spark.sql.autoBroadcastJoinThreshold"], "-1")
        self.assertEqual(conf["spark.sql.adaptive.enabled"], "true")
        self.assertNotIn("spark.sql.sources.v2.bucketing.enabled", conf)
        self.assertEqual(result["manual_actions"], [])

    def test_partitions_grow_with_input_and_are_capped(self):
        self.assertEqual(advise([], [table("big", 10**9, 3_200, 400)], slots=4)["sql_conf"]["spark.sql.shuffle.partitions"], "50")
        self.assertEqual(advise([], [table("huge", 10**9, 64_000, 1000)], slots=4)["sql_conf"]["spark.sql.shuffle.partitions"], "200")

    def test_locality_wait_only_when_a_table_has_fewer_files_than_slots(self):
        result = advise([], [table("wai", 7_000_000, 46, 1), table("works", 2_000_000, 120, 322)], slots=4)
        self.assertEqual(result["launch_conf"], {"spark.locality.wait": "0"})
        self.assertEqual(advise([], [table("copy", 7_000_000, 46, 16)], slots=4)["launch_conf"], {})

    def test_storage_partitioned_settings_for_co_bucketed_join(self):
        base = table("base", 7_000_000, 40, 16, BUCKETED)
        conf = advise([(base, base, "work_id")], [base], slots=4)["sql_conf"]
        self.assertEqual(conf["spark.sql.sources.v2.bucketing.enabled"], "true")
        self.assertEqual(conf["spark.sql.iceberg.planning.preserve-data-grouping"], "true")

    def test_salting_is_a_manual_followup_only_for_hot_institution_joins(self):
        t = table("t", 10, 1, 4)
        result = advise([(t, t, "institution_id")], [t], 4, 0.3)
        self.assertIn("--variant salt", result["manual_actions"][0])
        self.assertEqual(advise([(t, t, "work_id")], [t], 4, 0.3)["manual_actions"], [])

    def test_slots_must_be_positive(self):
        with self.assertRaises(ValueError):
            advise([], [], slots=0)

    def test_tuning_job_renders(self):
        from infra.gke_jobs import main as render
        with contextlib.redirect_stdout(io.StringIO()):
            manifest = render(["--image", "us-central1-docker.pkg.dev/project/repo/image:tag", "tuning",
                               "--name", "tune-advice", "--workers", "4", "--extra-conf", "spark.locality.wait=0",
                               "--", "--schema", "run_x", "--advise-only"])
        container = manifest["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["args"], ["tuning", "--schema", "run_x", "--advise-only"])
        env = {item["name"]: item.get("value") for item in container["env"]}
        self.assertEqual(env["SPARK_EXTRA_CONF"], "spark.locality.wait=0")


@unittest.skipUnless(os.environ.get("RUN_SPARK_TESTS") == "1", "Set RUN_SPARK_TESTS=1 with Spark/JDK17/Iceberg runtime")
class SparkTuningTests(unittest.TestCase):
    SCHEMA = "run_tuning_fixture"

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.temp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temp.name)
        builder = (SparkSession.builder.master("local[2]").appName("tuning-tests")
                   .config("spark.sql.shuffle.partitions", "4")
                   .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                   .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
                   .config("spark.sql.catalog.lake.type", "hadoop")
                   .config("spark.sql.catalog.lake.warehouse", (cls.root / "warehouse").as_uri()))
        if os.environ.get("ICEBERG_JAR"):
            builder = builder.config("spark.jars", os.environ["ICEBERG_JAR"])
        cls.spark = builder.getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
        spark, ns = cls.spark, "lake." + cls.SCHEMA
        spark.sql(f"CREATE NAMESPACE {ns}")
        affiliations = {"W1": ["I1", "I2"], "W2": ["I1", "I2", "I3"], "W3": ["I2", "I3"], "W4": ["I4"],
                        "W5": ["I1", "I4", "I5"], "W6": [], "W7": ["I2", "I5"], "W8": ["I1", "I3", "I4", "I5"]}
        works = [(w, 2020 + i % 3) for i, w in enumerate(sorted(affiliations))]
        spark.createDataFrame(works, "work_id STRING, publication_year INT").writeTo(f"{ns}.works").using("iceberg").create()
        rows = [(w, "A" + i[1:], i) for w, insts in affiliations.items() for i in insts] + [("W1", "A9", "I1")]
        (spark.createDataFrame(rows, "work_id STRING, author_id STRING, institution_id STRING")
         .writeTo(f"{ns}.work_author_institutions").using("iceberg").create())
        institutions = [("I1", "VN"), ("I2", "US"), ("I3", "US"), ("I4", "FR"), ("I5", None)]
        (spark.createDataFrame(institutions, "institution_id STRING, country_code STRING")
         .writeTo(f"{ns}.institutions").using("iceberg").create())
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.control")
        spark.sql("CREATE TABLE IF NOT EXISTS lake.control.publications (schema_name STRING, run_id STRING) USING iceberg")
        spark.sql(f"INSERT INTO lake.control.publications VALUES ('{cls.SCHEMA}', 'tuning_fixture')")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temp.cleanup()

    def test_variants_agree_and_the_bucketed_join_does_not_shuffle(self):
        from experiments.tuning import advise_only, run
        out = self.root / "evidence"
        for workload in ("country", "collaboration"):
            digests = {}
            for variant in ("default", "auto", "plain", "bucketed"):
                records = run(self.spark, self.SCHEMA, workload, variant, f"t_{workload}_{variant}", out,
                              repeats=1, buckets=4)
                digests[variant] = records[0]["digest"]
                if variant == "auto":
                    joins = records[0]["plan"]["joins"]
                    self.assertEqual(joins.count("BroadcastHashJoin"), 2)
                    self.assertEqual(joins.count("SortMergeJoin"), 0 if workload == "country" else 1)
                if variant == "bucketed":
                    self.assertTrue(records[0]["in_place_join"], records[0]["plan"])
            self.assertEqual(len(set(digests.values())), 1, digests)
        advice = advise_only(self.spark, self.SCHEMA, out)
        self.assertEqual(set(advice), {"country", "collaboration"})
        self.assertTrue((out / "tuning_advice.json").exists())


if __name__ == "__main__":
    unittest.main()
