"""Versioned Spark/Iceberg batch: Silver -> DQ -> Gold -> publication registry.

Run with spark-submit and a frozen input manifest. Readers select one published
schema, never a moving set of per-table aliases. Failed candidates stay unpublished.
"""
import argparse
import hashlib
import json
import re
from pathlib import Path
from pyspark.sql import SparkSession, Window, functions as F
from pyspark import StorageLevel
from etl.build_tables import WORK_SCHEMA, DIM_SCHEMAS, oid
from etl.quality import gate

KEYS = {
    "works": ["work_id"], "authors": ["author_id"],
    "institutions": ["institution_id"], "topics": ["topic_id"],
    "work_authors": ["work_id", "author_id"],
    "work_author_institutions": ["work_id", "author_id", "institution_id"],
    "work_topics": ["work_id", "topic_id"],
    "work_references": ["work_id", "referenced_work_id"],
}


def namespace(run_id):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", run_id):
        raise ValueError("run_id: lowercase letter, then lowercase letters/digits/_, <=48 chars")
    return "lake.run_" + run_id


def save(frame, table, partition=None):
    writer = (frame.writeTo(table).using("iceberg")
              .tableProperty("format-version", "2")
              .tableProperty("write.format.default", "parquet"))
    if partition:
        writer = writer.partitionedBy(F.col(partition))
    writer.create()  # Immutable run: never overwrite a published table.


def prepare(spark, paths, entity, ns):
    key = KEYS[entity][0]
    prefix = {"works": "W", "authors": "A", "institutions": "I", "topics": "T"}[entity]
    schema = WORK_SCHEMA if entity == "works" else DIM_SCHEMAS[entity]
    # Preserve raw line + source path even when a field cannot be cast to schema.
    raw = (spark.read.text(paths).withColumnRenamed("value", "raw_json")
           .withColumn("source_file", F.input_file_name()))
    parsed = raw.withColumn("r", F.from_json("raw_json", schema, {"mode": "PERMISSIVE"}))
    parsed = parsed.withColumn(key, oid(F.col("r.id"), prefix))
    reason = (F.when(F.col("r").isNull() | F.col("r._corrupt_record").isNotNull(), "invalid_json_or_schema")
              .when(F.col(key).isNull(), "invalid_entity_id"))
    if entity == "works":
        reason = (reason.when(~F.col("r.publication_year").between(1000, 2100), "invalid_publication_year")
                  .when(F.col("r.cited_by_count") < 0, "negative_citations"))
    # Only quarantined rows need their raw line again; dropping it for valid rows
    # roughly halves the cached bytes that spill to executor disks on large inputs.
    parsed = (parsed.withColumn("reason", reason)
              .withColumn("raw_json", F.when(F.col("reason").isNotNull(), F.col("raw_json"))).cache())
    total = parsed.count()
    bad = parsed.where("reason IS NOT NULL")
    rejected = bad.count()
    save(bad.select("source_file", "raw_json", "reason").withColumn("entity", F.lit(entity)),
         ns + ".quarantine_" + entity)
    valid = parsed.where("reason IS NULL").select("r.*", key, "source_file")
    # Build tie-break expression against actual flattened columns.
    window = Window.partitionBy(key).orderBy(F.col("updated_date").desc_nulls_last(),
                   F.sha2(F.to_json(F.struct(*[F.col(c) for c in valid.columns if c != "source_file"])), 256).desc())
    rows = valid.withColumn("_row", F.row_number().over(window)).where("_row=1").drop("_row", "_corrupt_record")
    rows = rows.persist(StorageLevel.DISK_ONLY)  # Keep lineage to frozen raw for executor-loss recomputation.
    counts = {}
    if entity == "works":
        stats = rows.agg(F.count("*").alias("output"), F.count("publication_year").alias("dated")).first()
        output = stats.output
        counts["missing_publication_year"] = output - stats.dated
    else:
        output = rows.count()
    parsed.unpersist()
    return rows, {"input": total, "rejected": rejected, "output": output,
                  "deduplicated": total-rejected-output, **counts}


def work_tables(frame):
    works = frame.select("work_id", "title", "publication_year", "cited_by_count",
                F.col("open_access.is_oa").alias("is_oa"),
                oid(F.col("primary_location.source.id"), "S").alias("source_id"),
                oid(F.col("primary_topic.id"), "T").alias("primary_topic_id"))
    a = (frame.select("work_id", F.explode("authorships").alias("a"))
         .withColumn("author_id", oid(F.col("a.author.id"), "A")).where("author_id IS NOT NULL"))
    affiliations = (a.select("work_id", "author_id", F.explode("a.institutions").alias("i"))
                    .select("work_id", "author_id", oid(F.col("i.id"), "I").alias("institution_id")))
    topics = frame.select("work_id", F.explode("topics").alias("t")).select(
                "work_id", oid(F.col("t.id"), "T").alias("topic_id"))
    refs = frame.select("work_id", F.explode("referenced_works").alias("r")).select(
                "work_id", oid(F.col("r"), "W").alias("referenced_work_id"))
    return {"works": works, "work_authors": a.select("work_id", "author_id").distinct(),
            "work_author_institutions": affiliations.where("institution_id IS NOT NULL").distinct(),
            "work_topics": topics.where("topic_id IS NOT NULL").distinct(),
            "work_references": refs.where("referenced_work_id IS NOT NULL").distinct()}


def file_stats(spark, table):
    """Data-file count, bytes and rows from Iceberg metadata; no data scan."""
    row = spark.sql(f"""SELECT COUNT(*) AS files, COALESCE(SUM(file_size_in_bytes), 0) AS bytes,
                        COALESCE(SUM(record_count), 0) AS records FROM {table}.files""").first()
    return {"files": row.files, "bytes": row.bytes, "records": row.records}


def compact(spark, ns, names, target_mb):
    """Bin-pack small data files (Iceberg rewrite_data_files) before publication.

    The commit is atomic: a failed rewrite leaves the table unchanged, so errors
    are recorded and publication continues. Row counts must not change.
    """
    target = int(target_mb) * 1024 * 1024
    stats = {}
    for name in names:
        table = ns + "." + name
        before = file_stats(spark, table)
        entry = {"before": before}
        try:
            result = spark.sql(f"""CALL lake.system.rewrite_data_files(table => '{ns.split('.', 1)[1]}.{name}',
                                   options => map('target-file-size-bytes', '{target}', 'min-input-files', '2'))""").first()
            entry["rewritten_files"], entry["added_files"] = result.rewritten_data_files_count, result.added_data_files_count
        except Exception as exc:  # noqa: BLE001 - table is unchanged when the rewrite does not commit
            entry["error"] = type(exc).__name__ + ": " + str(exc)[:300]
        entry["after"] = file_stats(spark, table)
        if entry["after"]["records"] != before["records"]:
            raise ValueError("Compaction changed row count: " + table)
        stats[name] = entry
    return {"target_file_mb": int(target_mb), "tables": stats,
            "files_before": sum(s["before"]["files"] for s in stats.values()),
            "files_after": sum(s["after"]["files"] for s in stats.values())}


def pipeline(spark, manifest, run_id, code_version, max_reject=0.01, min_coverage=0.99,
             sql_dir="analytics/sql", compact_target_mb=128):
    ns = namespace(run_id)
    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":"))
    if not manifest.get("snapshot") or not manifest.get("objects"):
        raise ValueError("Frozen snapshot identifier and object inventory required")
    for entity in ("works", "institutions", "topics"):
        if not manifest.get("entities", {}).get(entity):
            raise ValueError("Missing entity paths: " + entity)
    dim_entities = [name for name in DIM_SCHEMAS if manifest["entities"].get(name)]
    table_keys = {name: keys for name, keys in KEYS.items() if name != "authors" or "authors" in dim_entities}
    inventory_paths = set()
    for obj in manifest["objects"]:
        uri = obj["uri"]
        if uri in inventory_paths or not re.fullmatch(r"[0-9a-f]{64}", obj["sha256"]):
            raise ValueError("Duplicate input URI or invalid SHA256")
        if obj["entity"] not in manifest["entities"] or uri not in manifest["entities"][obj["entity"]]:
            raise ValueError("Inventory entity/path mismatch")
        inventory_paths.add(uri)
        path = spark._jvm.org.apache.hadoop.fs.Path(uri)
        actual_size = path.getFileSystem(spark._jsc.hadoopConfiguration()).getFileStatus(path).getLen()
        if actual_size != obj["size"]:
            raise ValueError("Frozen input size changed: " + uri)
    if inventory_paths != {uri for paths in manifest["entities"].values() for uri in paths}:
        raise ValueError("Every input path must be listed in frozen inventory")
    # Existing namespace means collision/retry: a fresh run id is required.
    spark.sql(f"CREATE NAMESPACE {ns}")
    report = {"run_id": run_id, "schema": ns, "snapshot": manifest["snapshot"],
              "manifest_sha256": hashlib.sha256(canonical.encode()).hexdigest(),
              "code_version": code_version, "entities": {}, "coverage": {},
              "duplicate_keys": 0, "gold_mismatches": 0}
    frame, report["entities"]["works"] = prepare(spark, manifest["entities"]["works"], "works", ns)
    tables = work_tables(frame)
    for name, table in tables.items():
        save(table, ns + "." + name, "publication_year" if name == "works" else None)
    frame.unpersist()
    for entity in dim_entities:
        dim, counts = prepare(spark, manifest["entities"][entity], entity, ns)
        prepared = dim
        key = KEYS[entity][0]
        if entity == "authors":
            needed = spark.table(ns + ".work_authors").select(key).distinct()
            dim = dim.select(key, "display_name")
        elif entity == "institutions":
            needed = spark.table(ns + ".work_author_institutions").select(key).distinct()
            dim = dim.select(key, "display_name", "country_code")
        else:
            needed = spark.table(ns + ".work_topics").select(key).union(
                spark.table(ns + ".works").select(F.col("primary_topic_id").alias(key))).where(F.col(key).isNotNull()).distinct()
            dim = dim.select(key, "display_name", F.col("field.id").alias("field_id"), F.col("field.display_name").alias("field_name"))
        dim = dim.join(needed, key, "left_semi")
        save(dim, ns + "." + entity)
        counts["selected_output"] = spark.table(ns + "." + entity).count()
        report["entities"][entity] = counts
        report["coverage"][entity] = {"total": needed.count(), "matched": needed.join(dim, key, "left_semi").count()}
        prepared.unpersist()
    for name, keys in table_keys.items():
        table = spark.table(ns + "." + name)
        report["duplicate_keys"] += table.groupBy(*keys).count().where("count > 1").count()
    refs = spark.table(ns + ".work_references")
    ref_count = refs.count()
    targets = spark.table(ns + ".works").select(F.col("work_id").alias("target_id"))
    internal = refs.join(targets, refs.referenced_work_id == targets.target_id, "left_semi").count()
    report["citation_closure"] = internal / ref_count if ref_count else None
    failures = gate(report, max_reject, min_coverage)
    # Temporary views resolve all SQL against this candidate only.
    if "authors" not in dim_entities:
        spark.catalog.dropTempView("authors")
    for name in table_keys:
        spark.table(ns + "." + name).createOrReplaceTempView(name)
    if not failures:
        for path in sorted(Path(sql_dir).glob("*.sql")):
            name = "gold_" + path.stem
            expected = spark.sql(path.read_text(encoding="utf-8"))
            save(expected, ns + "." + name)
        # Independent, cheaper invariants; do not rerun every expensive Gold query.
        works_counts = report["entities"]["works"]
        dated_count = works_counts["output"] - works_counts["missing_publication_year"]
        pub_count = spark.table(ns+".gold_01_publications").agg(F.sum("publications")).first()[0] or 0
        oa_count = spark.table(ns+".gold_05_oa").agg(F.sum("total_works")).first()[0] or 0
        wi = spark.table(ns+".work_author_institutions").select("work_id", "institution_id").distinct()
        sizes = wi.groupBy("work_id").count()
        expected_pairs = sizes.agg(F.sum(F.expr("count * (count - 1) DIV 2"))).first()[0] or 0
        actual_pairs = spark.table(ns+".gold_04_collaboration").agg(F.sum("shared_works")).first()[0] or 0
        report["gold_validation"] = {"publications": [dated_count, pub_count], "oa_total": [dated_count, oa_count],
                                     "collaboration_pairs": [expected_pairs, actual_pairs]}
        report["gold_mismatches"] = sum(a != b for a, b in report["gold_validation"].values())
    failures = gate(report, max_reject, min_coverage)
    if not failures and compact_target_mb:
        # Shuffle writes leave ~spark.sql.shuffle.partitions small files per table.
        names = sorted(t.tableName for t in spark.sql(f"SHOW TABLES IN {ns}").collect()
                       if not t.isTemporary and not t.tableName.startswith("quarantine_"))
        report["compaction"] = compact(spark, ns, names, compact_target_mb)
    report["failures"] = failures
    report["status"] = "rejected" if failures else "published"
    # Persist diagnostics before refusing publication.
    save(spark.createDataFrame([(json.dumps(report, sort_keys=True),)], "report_json STRING"), ns + ".dq_report")
    if failures:
        raise ValueError("DQ gate rejected candidate: " + "; ".join(failures))
    snapshots = {}
    for table in spark.sql(f"SHOW TABLES IN {ns}").collect():
        name = table.tableName
        if table.isTemporary:
            continue
        snapshots[name] = spark.sql(f"SELECT snapshot_id FROM {ns}.{name}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.control")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.control.publications
              (run_id STRING, schema_name STRING, manifest_sha256 STRING, code_version STRING,
               published_at TIMESTAMP, snapshots_json STRING) USING iceberg""")
    publication = spark.createDataFrame([(run_id, ns.split('.')[1], report["manifest_sha256"], code_version,
                                          json.dumps(snapshots, sort_keys=True))],
                   "run_id STRING, schema_name STRING, manifest_sha256 STRING, code_version STRING, snapshots_json STRING")
    publication.withColumn("published_at", F.current_timestamp()).writeTo("lake.control.publications").append()
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--code-version", required=True)
    parser.add_argument("--max-reject", type=float, default=0.01)
    parser.add_argument("--min-coverage", type=float, default=0.99)
    parser.add_argument("--compact-target-mb", type=int, default=128,
                        help="Bin-pack data files to this size before publication; 0 disables")
    args = parser.parse_args()
    if args.compact_target_mb < 0:
        raise ValueError("--compact-target-mb must be >= 0")
    spark = SparkSession.builder.appName("openalex-pipeline").getOrCreate()
    try:
        report = pipeline(spark, json.loads(Path(args.manifest).read_text(encoding="utf-8")),
                          args.run_id, args.code_version, args.max_reject, args.min_coverage,
                          compact_target_mb=args.compact_target_mb)
        print(json.dumps(report, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
