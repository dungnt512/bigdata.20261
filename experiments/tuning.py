"""Default Spark settings versus the rule-based join optimizer (experiments/optimizer.py).

variant   join inputs                                                  Spark settings
default   production tables of the run schema                          Spark defaults
auto      production tables                                            optimizer
plain     copies of the join inputs written as N files, unpartitioned  optimizer
bucketed  copies of the join inputs, partitioned by bucket(N, work_id) optimizer -> storage-partitioned join

All variants of one workload compute the same result (checked by digest). Copies are written once per
application; their write time is reported as layout cost and never counted in the query time.
Scheduler settings (spark.locality.wait) only take effect at launch: --advise-only prints them for the job
spec, and every run records whether the recommended launch settings were active.
"""
import argparse
from dataclasses import replace
import json
from pathlib import Path
import re
import time

from experiments.benchmark import digest_rows
from experiments.optimizer import advise, bucket_count, table_stats

VARIANTS = ("default", "auto", "plain", "bucketed")
WORKLOADS = ("country", "collaboration")
SPARK_DEFAULTS = {"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.coalescePartitions.enabled": "true",
                  "spark.sql.adaptive.skewJoin.enabled": "true",
                  "spark.sql.autoBroadcastJoinThreshold": str(10 * 1024 * 1024),
                  "spark.sql.shuffle.partitions": "200", "spark.sql.sources.v2.bucketing.enabled": "false"}
SHUFFLE = re.compile(r"(?<!Broadcast)Exchange hashpartitioning")
KEY_SHUFFLE = re.compile(r"(?<!Broadcast)Exchange hashpartitioning\(work_id")


def executor_slots(spark):
    conf = spark.sparkContext.getConf()
    executors = int(conf.get("spark.executor.instances", "0") or 0)
    cores = int(conf.get("spark.executor.cores", "1") or 1)
    return executors * cores if executors else spark.sparkContext.defaultParallelism


def sources(spark, schema):
    affiliations = (spark.table(f"lake.{schema}.work_author_institutions")
                    .select("work_id", "institution_id").distinct())
    works = spark.table(f"lake.{schema}.works").select("work_id", "publication_year")
    return affiliations, works


def build_copies(spark, schema, workload, variant, label, buckets):
    """Write the join inputs once: N files without partitioning, or N buckets by work_id."""
    from pyspark.sql import functions as F
    affiliations, works = sources(spark, schema)
    frames = ({"aff": affiliations, "works": works} if workload == "country"
              else {"base": affiliations.join(works, "work_id")})
    built = {}
    for name, frame in frames.items():
        table = f"lake.{schema}.tune_{label}_{name}"
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        if variant == "plain":
            writer = frame.repartition(buckets).writeTo(table).using("iceberg")
        else:
            writer = frame.writeTo(table).using("iceberg").partitionedBy(F.bucket(buckets, "work_id"))
        started = time.perf_counter()
        writer.create()
        built[name] = {"table": table, "write_seconds": round(time.perf_counter() - started, 3)}
    return built


def hot_key_share(spark, schema):
    """Share of the most frequent institution among distinct (work, institution) pairs."""
    from pyspark.sql import functions as F
    affiliations, _ = sources(spark, schema)
    counts = affiliations.groupBy("institution_id").count()
    top = counts.orderBy(F.desc("count")).first()
    total = counts.agg(F.sum("count")).first()[0] or 0
    return (top["count"] / total) if top and total else 0.0


def optimizer_advice(spark, schema, workload, variant, built, slots, hot_share):
    if variant == "auto":
        aff = table_stats(spark, f"lake.{schema}.work_author_institutions", "aff")
        works = table_stats(spark, f"lake.{schema}.works", "works")
    elif workload == "collaboration":
        base = table_stats(spark, built["base"]["table"], "base")
        return advise([(base, base, "work_id")], [base], slots, hot_share)
    else:
        aff, works = [table_stats(spark, built[name]["table"], name) for name in ("aff", "works")]
    # The projected join output has no measured file size or bucket spec.
    base = replace(aff, name="base", buckets=(), can_broadcast=False)
    if workload == "collaboration":
        return advise([(aff, works, "work_id"), (base, base, "work_id")], [aff, works], slots, hot_share)
    institutions = table_stats(spark, f"lake.{schema}.institutions", "institutions")
    return advise([(aff, works, "work_id"), (base, institutions, "institution_id")],
                  [aff, works, institutions], slots, hot_share)


def hinted_inputs(left, right, decision, left_name):
    if decision["strategy"] == "broadcast":
        if decision["broadcast"] == left_name:
            return left.hint("broadcast"), right
        return left, right.hint("broadcast")
    return left.hint("merge"), right.hint("merge")


def query(spark, schema, workload, frames, advice):
    from pyspark.sql import functions as F
    decisions = iter(advice["decisions"] if advice else [])
    if "base" in frames:
        base = frames["base"]
    else:
        affiliations, works = frames["aff"], frames["works"]
        if advice:
            affiliations, works = hinted_inputs(affiliations, works, next(decisions), "aff")
        base = affiliations.join(works, "work_id")
    if workload == "country":
        institutions = spark.table(f"lake.{schema}.institutions").select("institution_id", "country_code")
        if advice:
            base, institutions = hinted_inputs(base, institutions, next(decisions), "base")
        joined = base.join(institutions, "institution_id")
        return joined.groupBy("country_code", "publication_year").count()
    left, right = base.alias("a"), base.alias("b")
    if advice:
        left, right = hinted_inputs(left, right, next(decisions), "base")
    pairs = left.join(right, (F.col("a.work_id") == F.col("b.work_id")) &
                      (F.col("a.institution_id") < F.col("b.institution_id")))
    return pairs.groupBy(F.col("a.publication_year").alias("publication_year")).count()


def final_plan(plan):
    """With AQE the plan string holds the final and the initial plan; keep the final one."""
    if "== Final Plan ==" in plan:
        return plan.split("== Final Plan ==", 1)[1].split("== Initial Plan ==", 1)[0]
    return plan


def plan_summary(plan):
    plan = final_plan(plan)
    return {"shuffle_exchanges": len(SHUFFLE.findall(plan)), "work_id_shuffles": len(KEY_SHUFFLE.findall(plan)),
            "broadcast_exchanges": plan.count("BroadcastExchange"),
            "joins": re.findall(r"(SortMergeJoin|BroadcastHashJoin|ShuffledHashJoin)", plan)}


def check_inputs(spark, schema, workload, variant, label, repeats):
    from pyspark.sql import functions as F
    if not re.fullmatch(r"run_[a-z][a-z0-9_]{0,47}", schema):
        raise ValueError("Use a versioned run schema")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,50}", label):
        raise ValueError("Unsafe experiment label")
    if workload not in WORKLOADS or variant not in VARIANTS or repeats < 1:
        raise ValueError("Unknown workload/variant or invalid repeats")
    if not spark.table("lake.control.publications").where(F.col("schema_name") == schema).limit(1).count():
        raise ValueError("Input schema has not passed the publication gate")


def run(spark, schema, workload, variant, label, output, repeats=3, buckets=None):
    check_inputs(spark, schema, workload, variant, label, repeats)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    slots = executor_slots(spark)
    buckets = buckets or bucket_count(slots)
    built = build_copies(spark, schema, workload, variant, label, buckets) if variant in ("plain", "bucketed") else {}
    if variant == "default":
        advice, sql_conf = None, dict(SPARK_DEFAULTS)
    else:
        advice = optimizer_advice(spark, schema, workload, variant, built, slots, hot_key_share(spark, schema))
        sql_conf = advice["sql_conf"]
    for key, value in sql_conf.items():
        spark.conf.set(key, value)
    active = spark.sparkContext.getConf()
    launch = {key: {"recommended": value, "active": active.get(key, None)}
              for key, value in (advice["launch_conf"] if advice else {}).items()}
    frames = ({name: spark.table(item["table"]) for name, item in built.items()} if built
              else dict(zip(("aff", "works"), sources(spark, schema))))
    (output / f"{label}.advice.json").write_text(json.dumps(
        {"label": label, "workload": workload, "variant": variant, "slots": slots, "buckets": buckets,
         "copies": built, "sql_conf": sql_conf, "launch": launch, "advice": advice}, indent=1), encoding="utf-8")
    records = []
    for attempt in range(repeats):
        spark.catalog.clearCache()
        group = f"{label}_{attempt}"
        spark.sparkContext.setJobGroup(group, group)
        result = query(spark, schema, workload, frames, advice)
        started = time.perf_counter()
        try:
            rows = result.collect()  # bounded: countries x years, or years
        finally:
            spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
            spark.sparkContext.setLocalProperty("spark.job.description", None)
        seconds = time.perf_counter() - started
        plan = result._jdf.queryExecution().executedPlan().toString()
        (output / f"{group}.plan.txt").write_text(plan, encoding="utf-8")
        summary = plan_summary(plan)
        record = dict(label=label, attempt=attempt, job_group=group, application_id=spark.sparkContext.applicationId,
                      workload=workload, variant=variant, schema=schema, seconds=seconds, output_rows=len(rows),
                      digest=digest_rows(rows), slots=slots, buckets=buckets, plan=summary,
                      in_place_join=variant == "bucketed" and summary["work_id_shuffles"] == 0,
                      launch=launch, copies={k: v["write_seconds"] for k, v in built.items()})
        records.append(record)
        with (output / (label + ".jsonl")).open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record) + "\n")
        print(json.dumps({k: record[k] for k in ("label", "attempt", "seconds", "digest", "plan", "in_place_join")}),
              flush=True)
    if len({r["digest"] for r in records}) != 1:
        raise AssertionError("Non-deterministic results")
    return records


def advise_only(spark, schema, output):
    """Optimizer advice for the production tables, so jobs can be launched with its scheduler settings."""
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    slots, share = executor_slots(spark), hot_key_share(spark, schema)
    result = {}
    for workload in WORKLOADS:
        advice = optimizer_advice(spark, schema, workload, "auto", {}, slots, share)
        result[workload] = advice
        conf = ";".join(f"{k}={v}" for k, v in advice["launch_conf"].items())
        print(f"LAUNCH_CONF {workload} {conf or '-'}", flush=True)
    (output / "tuning_advice.json").write_text(json.dumps(result, indent=1), encoding="utf-8")
    return result


def main():
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", required=True)
    parser.add_argument("--workload", choices=WORKLOADS)
    parser.add_argument("--variant", choices=VARIANTS)
    parser.add_argument("--label")
    parser.add_argument("--output", default="/evidence")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--buckets", type=int)
    parser.add_argument("--advise-only", action="store_true")
    args = parser.parse_args()
    if not args.advise_only and not (args.workload and args.variant and args.label):
        parser.error("--workload, --variant and --label are required unless --advise-only")
    spark = SparkSession.builder.appName("openalex-tuning").getOrCreate()
    try:
        if args.advise_only:
            advise_only(spark, args.schema, args.output)
        else:
            run(spark, args.schema, args.workload, args.variant, args.label, args.output, args.repeats, args.buckets)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
