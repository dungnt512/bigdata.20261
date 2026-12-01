"""One configuration per Spark application; compare result digests across variants.

Country/year output is deliberately bounded. Timing includes collect of aggregates,
not output Parquet writes. Event-log metrics are extracted after application exit.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import time


def salted_join(left, right, key, buckets, hot_keys):
    from pyspark.sql import functions as F
    if not isinstance(buckets, int) or not 1 <= buckets <= 128:
        raise ValueError("buckets must be 1..128")
    # Inner equijoin: null keys are discarded by both ordinary and salted join.
    left = left.withColumn("_salt", F.when(F.col(key).isin(hot_keys),
             F.pmod(F.xxhash64("work_id"), F.lit(buckets))).otherwise(F.lit(0)))
    right = right.withColumn("_salts", F.when(F.col(key).isin(hot_keys),
              F.sequence(F.lit(0), F.lit(buckets-1))).otherwise(F.array(F.lit(0))))
    right = right.withColumn("_salt", F.explode("_salts")).drop("_salts")
    return left.join(right, [key, "_salt"], "inner").drop("_salt")


def digest_rows(rows):
    encoded = sorted(json.dumps(row.asDict() if hasattr(row, "asDict") else row,
                                sort_keys=True, default=str, separators=(",", ":")) for row in rows)
    return hashlib.sha256("\n".join(encoded).encode()).hexdigest()


def run(spark, schema, variant, percent, output, label, repeats=3, layout=None, year=None, workload="country"):
    from pyspark.sql import functions as F
    if not re.fullmatch(r"run_[a-z][a-z0-9_]{0,47}", schema):
        raise ValueError("Use a versioned run schema")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,60}", label):
        raise ValueError("Unsafe experiment label")
    if not 0 < percent <= 100 or repeats < 1:
        raise ValueError("Invalid percent/repeats")
    if workload not in ("country", "collaboration") or (workload == "collaboration" and variant not in ("smj", "repartition")):
        raise ValueError("Large/large collaboration permits smj or repartition, never broadcast")
    if workload == "country" and variant == "repartition":
        raise ValueError("repartition variant is for collaboration")
    if not spark.table("lake.control.publications").where(F.col("schema_name") == schema).limit(1).count():
        raise ValueError("Benchmark input schema has not passed publication gate")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    spark.conf.set("spark.sql.adaptive.enabled", str(variant == "aqe").lower())
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    works = spark.table(f"lake.{schema}.works").where(
        F.pmod(F.xxhash64("work_id", F.lit(42)), F.lit(10000)) < int(percent*100))
    affiliations = spark.table(f"lake.{schema}.work_author_institutions").select("work_id", "institution_id").distinct()
    institutions = spark.table(f"lake.{schema}.institutions")
    base = affiliations.join(works.select("work_id", "publication_year"), "work_id")
    # Same logical input, genuinely rewritten alternative physical layouts.
    if layout:
        table = f"lake.{schema}.bench_{label}"
        writer = base.writeTo(table).using("iceberg").tableProperty("write.format.default", "parquet")
        if layout == "year":
            writer = writer.partitionedBy("publication_year")
        elif layout == "bucket":
            writer = writer.partitionedBy("publication_year", F.bucket(16, "work_id"))
        writer.create()
        base = spark.table(table)
    if year is not None:
        base = base.where(F.col("publication_year") == year)
    hot = [r.institution_id for r in base.groupBy("institution_id").count().orderBy(F.desc("count")).limit(10).collect()]
    top = [r.asDict() for r in base.groupBy("institution_id").count().orderBy(F.desc("count")).limit(20).collect()]
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    input_count = base.count()
    records = []
    for attempt in range(repeats):
        spark.catalog.clearCache()
        group = f"{label}_{attempt}"
        spark.sparkContext.setJobGroup(group, group)
        if workload == "collaboration":
            pair_input = base.repartition("work_id") if variant == "repartition" else base
            a, b = pair_input.hint("merge").alias("a"), pair_input.hint("merge").alias("b")
            pairs = a.join(b, (F.col("a.work_id") == F.col("b.work_id")) &
                           (F.col("a.institution_id") < F.col("b.institution_id")))
            # Full self-join is executed; only bounded final yearly counts are collected.
            result = pairs.select(F.col("a.publication_year").alias("publication_year")).groupBy("publication_year").count()
        elif variant == "salt":
            joined = salted_join(base, institutions, "institution_id", 16, hot)
        else:
            hint = {"smj": "merge", "bhj": "broadcast", "shj": "shuffle_hash", "aqe": "merge"}[variant]
            joined = base.hint(hint).join(institutions.hint(hint), "institution_id")
        if workload == "country":
            result = joined.groupBy("country_code", "publication_year").count()
        before = result._jdf.queryExecution().executedPlan().toString()
        started = time.perf_counter()
        try:
            rows = result.collect()  # Bounded by countries x years, never collect the large input.
        finally:
            spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
            spark.sparkContext.setLocalProperty("spark.job.description", None)
        seconds = time.perf_counter() - started
        after = result._jdf.queryExecution().executedPlan().toString()
        (output / f"{group}.plan.txt").write_text("BEFORE\n"+before+"\nAFTER ACTION\n"+after, encoding="utf-8")
        marker = {"smj": "SortMergeJoin", "bhj": "BroadcastHashJoin", "shj": "ShuffledHashJoin"}.get(variant)
        if marker and marker not in after:
            raise RuntimeError(f"Expected {marker}; inspect final plan")
        record = dict(label=label, attempt=attempt, job_group=group,
                      application_id=spark.sparkContext.applicationId, variant=variant, workload=workload, schema=schema,
                      percent=percent, input_rows=input_count, layout=layout, year=year, seconds=seconds,
                      output_rows=len(rows), digest=digest_rows(rows), top_keys=top,
                      executor_instances=spark.sparkContext.getConf().get("spark.executor.instances", "local-or-unspecified"),
                      executor_cores=spark.sparkContext.getConf().get("spark.executor.cores", "unspecified"),
                      executor_memory=spark.sparkContext.getConf().get("spark.executor.memory", "unspecified"),
                      cache="Spark cache cleared; OS/object-store cache uncontrolled")
        records.append(record)
        with (output / (label+".jsonl")).open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record)+"\n")
    if len({r["digest"] for r in records}) != 1:
        raise AssertionError("Non-deterministic benchmark results")
    return records


def main():
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", required=True)
    parser.add_argument("--variant", choices=["smj", "bhj", "shj", "aqe", "salt", "repartition"], required=True)
    parser.add_argument("--workload", choices=["country", "collaboration"], default="country")
    parser.add_argument("--percent", type=float, default=100)
    parser.add_argument("--layout", choices=["none", "year", "bucket"])
    parser.add_argument("--label", required=True)
    parser.add_argument("--output", default="/evidence")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--year", type=int, help="Optional selected-year query to measure pruning")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("openalex-benchmark").getOrCreate()
    try:
        run(spark, args.schema, args.variant, args.percent, args.output, args.label, args.repeats, args.layout, args.year, args.workload)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
