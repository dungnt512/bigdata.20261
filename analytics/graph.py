"""Graph-like analytics on a published run: collaboration network and bounded citation PageRank.

PageRank is written with DataFrame joins so that its physical plan is visible:
every iteration joins the cached edge list, hash-partitioned by source, with the
current ranks (hash-partitioned by node id with the same partition count, so the
planner can reuse both layouts instead of reshuffling the edges) and aggregates
contributions by destination. Each new rank DataFrame references the previous
one twice, so without truncation the logical plan doubles every iteration.
``--checkpoint`` bounds that growth:

* ``reliable``: DataFrame.checkpoint to shared object storage; survives executor loss.
* ``local``: localCheckpoint on executor storage; cheaper, lost with its executor.
* ``none``: persist only; used to measure lineage growth (capped iterations).

Outputs are written into the published run namespace with new table names; the
run's core tables are never modified. A row in ``lake.control.derived`` records
the snapshot of each derived table.
"""
import argparse
import hashlib
import json
import re
import time
from pathlib import Path
from uuid import uuid4

DAMPING = 0.85
MAX_ITER_WITHOUT_CHECKPOINT = 10
# AQE renders an explain string of the whole plan at every stage update. Without
# truncation the doubling plan exhausted a 1 GB driver heap at iteration 6 (5-node test
# graph), so plan strings are capped; plan size is measured by counting leaves instead.
PLAN_STRING_LIMIT = 1_000_000


def numeric_id(column, prefix):
    """OpenAlex typed ID (e.g. I27837315) -> positive long; null when malformed."""
    from pyspark.sql import functions as F
    value = F.regexp_extract(column, "^" + prefix + "([1-9][0-9]{0,17})$", 1)
    return F.when(value != "", value.cast("long"))


def typed_id(column, prefix):
    from pyspark.sql import functions as F
    return F.concat(F.lit(prefix), column.cast("string"))


def reference_pagerank(edges, nodes, damping=DAMPING, iterations=100, tol=1e-12):
    """Pure-Python oracle for tests: weighted PageRank with uniform dangling redistribution."""
    nodes = sorted(set(nodes))
    n = len(nodes)
    out = {}
    for src, _dst, weight in edges:
        out[src] = out.get(src, 0.0) + weight
    rank = {v: 1.0 / n for v in nodes}
    for _ in range(iterations):
        dangling = sum(rank[v] for v in nodes if v not in out)
        new = {v: (1.0 - damping) / n + damping * dangling / n for v in nodes}
        for src, dst, weight in edges:
            new[dst] += damping * rank[src] * weight / out[src]
        delta = sum(abs(new[v] - rank[v]) for v in nodes)
        rank = new
        if delta < tol:
            break
    return rank


def pagerank(spark, edges, nodes, label, damping=DAMPING, max_iter=30, tol=1e-4,
             checkpoint="reliable", every=3, partitions=None, plan_iteration=2):
    """Weighted PageRank over (src, dst, weight) edges and (id) nodes, all ids LONG.

    Dangling nodes (no out-edge) redistribute their mass uniformly. Returns the
    final DataFrame (id, rank), one record per iteration and a summary that holds
    the physical plan of one representative iteration (before execution).
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    if checkpoint not in ("none", "local", "reliable"):
        raise ValueError("checkpoint must be none, local or reliable")
    if not 0 < damping < 1 or max_iter < 1 or every < 1:
        raise ValueError("Invalid PageRank parameters")
    if checkpoint == "none" and max_iter > MAX_ITER_WITHOUT_CHECKPOINT:
        raise ValueError("Without checkpoints the plan doubles per iteration; cap iterations")
    parts = partitions or int(spark.conf.get("spark.sql.shuffle.partitions"))
    spark.conf.set("spark.sql.maxPlanStringLength", str(PLAN_STRING_LIMIT))
    level = StorageLevel.MEMORY_AND_DISK
    sc = spark.sparkContext
    sc.setJobGroup(label + "_setup", label + "_setup")
    nodes = nodes.select("id").where(F.col("id").isNotNull()).distinct().repartition(parts, "id").persist(level)
    n = nodes.count()
    if n == 0:
        raise ValueError("Graph has no nodes")
    out = edges.groupBy("src").agg(F.sum("weight").alias("out_weight"))
    # Static input: normalise once, co-partition by src and keep it for every iteration.
    links = (edges.join(out, "src")
             .select("src", "dst", (F.col("weight") / F.col("out_weight")).alias("share"))
             .repartition(parts, "src").persist(level))
    edge_count = links.count()
    state = (nodes.join(out.select(F.col("src").alias("id"), F.lit(False).alias("dangling")), "id", "left")
             .select("id", F.coalesce(F.col("dangling"), F.lit(True)).alias("dangling"),
                     F.lit(1.0 / n).alias("rank"), F.lit(1.0 / n).alias("previous"))
             .persist(level))
    first = state.agg(F.sum(F.when(F.col("dangling"), F.col("rank")).otherwise(0.0)).alias("mass"),
                      F.sum(F.col("dangling").cast("long")).alias("count")).first()
    dangling_mass, dangling_count = first["mass"] or 0.0, first["count"]
    history = []
    iteration_plan = None
    for iteration in range(1, max_iter + 1):
        group = f"{label}_iter{iteration}"
        sc.setJobGroup(group, group)
        started = time.perf_counter()
        contributions = (links.join(state.select(F.col("id").alias("src"), "rank"), "src")
                         .groupBy("dst").agg(F.sum(F.col("rank") * F.col("share")).alias("incoming"))
                         .withColumnRenamed("dst", "id"))
        base = (1.0 - damping) / n + damping * dangling_mass / n
        new_state = (state.join(contributions, "id", "left")
                     .select("id", "dangling",
                             (F.lit(base) + F.lit(damping) * F.coalesce(F.col("incoming"), F.lit(0.0))).alias("rank"),
                             F.col("rank").alias("previous")))
        if iteration == plan_iteration or (iteration_plan is None and iteration == max_iter):
            iteration_plan = new_state._jdf.queryExecution().executedPlan().toString()
        checkpointed = checkpoint != "none" and iteration % every == 0
        cached = new_state.persist(level)
        if checkpointed:
            new_state = (cached.checkpoint(eager=True) if checkpoint == "reliable"
                         else cached.localCheckpoint(eager=True)).persist(level)
        else:
            new_state = cached
        stats = new_state.agg(F.sum(F.abs(F.col("rank") - F.col("previous"))).alias("delta"),
                              F.sum(F.when(F.col("dangling"), F.col("rank")).otherwise(0.0)).alias("mass"),
                              F.sum("rank").alias("total")).first()
        if checkpointed:
            cached.unpersist()
        # Leaves of the unanalysed logical plan: doubles per iteration without truncation,
        # 1 right after a checkpoint. Counted on the tree, never rendered as a string.
        plan_leaves = new_state._jdf.queryExecution().logical().collectLeaves().length()
        seconds = time.perf_counter() - started
        state.unpersist()
        state, dangling_mass = new_state, stats["mass"] or 0.0
        history.append({"label": label, "iteration": iteration, "seconds": seconds, "delta": stats["delta"],
                        "rank_total": stats["total"], "plan_leaves": plan_leaves, "checkpointed": checkpointed,
                        "checkpoint_mode": checkpoint, "job_group": group})
        print(json.dumps(history[-1]), flush=True)  # progress in pod logs, e.g. to time a fault injection
        if abs(stats["total"] - 1.0) > 1e-6:
            raise AssertionError(f"PageRank mass not conserved: {stats['total']}")
        if stats["delta"] < tol:
            break
    sc.setLocalProperty("spark.jobGroup.id", None)
    sc.setLocalProperty("spark.job.description", None)
    summary = {"label": label, "nodes": n, "edges": edge_count, "dangling_nodes": dangling_count,
               "iterations": len(history), "converged": history[-1]["delta"] < tol, "final_delta": history[-1]["delta"],
               "damping": damping, "tol": tol, "checkpoint": checkpoint, "every": every, "partitions": parts,
               "seconds": sum(h["seconds"] for h in history), "iteration_plan": iteration_plan}
    links.unpersist()
    nodes.unpersist()
    return state.select("id", "rank"), history, summary


def collaboration_graph(spark, ns):
    """Undirected weighted institution graph from the published Gold pair table."""
    from pyspark.sql import functions as F
    pairs = spark.table(ns + ".gold_04_collaboration").select(
        numeric_id(F.col("institution_a"), "I").alias("a"), numeric_id(F.col("institution_b"), "I").alias("b"),
        F.col("shared_works").cast("double").alias("weight")).where("a IS NOT NULL AND b IS NOT NULL")
    edges = pairs.select(F.col("a").alias("src"), F.col("b").alias("dst"), "weight").unionByName(
        pairs.select(F.col("b").alias("src"), F.col("a").alias("dst"), "weight"))
    nodes = spark.table(ns + ".work_author_institutions").select(numeric_id(F.col("institution_id"), "I").alias("id"))
    return edges, nodes


def citation_graph(spark, ns, scope):
    """Directed work -> referenced work graph bounded to the subset.

    induced: only references whose target is in the subset (metadata available).
    open: every reference; targets outside the subset become dangling sinks.
    """
    from pyspark.sql import functions as F
    refs = spark.table(ns + ".work_references").select(
        numeric_id(F.col("work_id"), "W").alias("src"), numeric_id(F.col("referenced_work_id"), "W").alias("dst"),
        F.lit(1.0).alias("weight")).where("src IS NOT NULL AND dst IS NOT NULL AND src != dst")
    works = spark.table(ns + ".works").select(numeric_id(F.col("work_id"), "W").alias("id"))
    if scope == "induced":
        refs = refs.join(works.select(F.col("id").alias("dst")), "dst", "left_semi")
        return refs, works
    if scope == "open":
        return refs, works.unionByName(refs.select(F.col("dst").alias("id")))
    raise ValueError("scope must be induced or open")


def save(spark, frame, table, output_id):
    from pyspark.errors import AnalysisException

    try:
        (frame.writeTo(table).using("iceberg").tableProperty("format-version", "2")
         .tableProperty("write.format.default", "parquet")
         .tableProperty("lake.graph-output-id", output_id).create())
        return
    except AnalysisException as exc:
        if exc.getErrorClass() != "TABLE_OR_VIEW_ALREADY_EXISTS":
            raise

    properties = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    previous = properties.get("lake.graph-output-id")
    if previous is None:
        # Tables created before the output ID was introduced can be reused if identical.
        existing = spark.table(table)
        if (existing.schema.simpleString() == frame.schema.simpleString()
                and not frame.exceptAll(existing).take(1) and not existing.exceptAll(frame).take(1)):
            return
    elif previous == output_id:
        return
    raise ValueError(f"{table} already exists with different graph inputs or settings")


def write_outputs(spark, ns, collab, citation, top_links, code_version, settings):
    """Resume identical writes and publish their snapshots together."""
    from pyspark.sql import Window, functions as F

    def output_id(graph, options):
        identity = json.dumps([ns, code_version, graph, settings, options], sort_keys=True)
        return hashlib.sha256(identity.encode("utf-8")).hexdigest()

    institutions = spark.table(ns + ".institutions")
    wi = spark.table(ns + ".work_author_institutions").select("work_id", "institution_id").distinct()
    pairs = spark.table(ns + ".gold_04_collaboration")
    created = []
    if collab is not None:
        collab_id = output_id("collaboration", top_links)
        ranks, _summary = collab
        degree = (pairs.select(F.col("institution_a").alias("institution_id"), "shared_works")
                  .unionByName(pairs.select(F.col("institution_b").alias("institution_id"), "shared_works"))
                  .groupBy("institution_id").agg(F.count("*").alias("partners"), F.sum("shared_works").alias("weighted_degree")))
        output = wi.groupBy("institution_id").agg(F.count("*").alias("works"))
        ranked = (ranks.select(typed_id(F.col("id"), "I").alias("institution_id"), F.col("rank").alias("pagerank"))
                  .join(institutions.select("institution_id", "display_name", "country_code"), "institution_id", "left")
                  .join(degree, "institution_id", "left").join(output, "institution_id", "left")
                  .fillna(0, ["partners", "weighted_degree", "works"])
                  .withColumn("rank_position", F.row_number().over(Window.orderBy(F.desc("pagerank"), "institution_id"))))
        save(spark, ranked, ns + ".graph_institution_rank", collab_id)
        top = spark.table(ns + ".graph_institution_rank").where(F.col("rank_position") <= top_links["nodes"])
        # Graph charts key nodes by label: suffix the country so equal display names stay distinct.
        label = F.concat(F.coalesce("display_name", "institution_id"),
                         F.lit(" ("), F.coalesce("country_code", F.lit("?")), F.lit(")"))
        names = top.select("institution_id", label.alias("name"), "country_code")
        links = (pairs.join(names.select(F.col("institution_id").alias("institution_a"), F.col("name").alias("source"),
                                         F.col("country_code").alias("source_country")), "institution_a")
                 .join(names.select(F.col("institution_id").alias("institution_b"), F.col("name").alias("target"),
                                    F.col("country_code").alias("target_country")), "institution_b")
                 .orderBy(F.desc("shared_works"), "institution_a", "institution_b").limit(top_links["edges"]))
        save(spark, links, ns + ".graph_top_links", collab_id)
        countries = (wi.join(institutions.select("institution_id", "country_code").where("country_code IS NOT NULL"),
                             "institution_id").select("work_id", "country_code").distinct())
        top20 = [r.country_code for r in countries.groupBy("country_code").count()
                 .orderBy(F.desc("count"), "country_code").limit(20).collect()]
        a, b = countries.alias("a"), countries.alias("b")
        country_pairs = (a.join(b, (F.col("a.work_id") == F.col("b.work_id")) & (F.col("a.country_code") < F.col("b.country_code")))
                         .groupBy(F.col("a.country_code").alias("country_a"), F.col("b.country_code").alias("country_b"))
                         .agg(F.count("*").alias("shared_works")))
        symmetric = country_pairs.unionByName(country_pairs.select(
            F.col("country_b").alias("country_a"), F.col("country_a").alias("country_b"), "shared_works"))
        save(spark, symmetric.withColumn("is_top20", F.col("country_a").isin(top20) & F.col("country_b").isin(top20)),
             ns + ".graph_country_links", collab_id)
        created += ["graph_institution_rank", "graph_top_links", "graph_country_links"]
    if citation is not None:
        ranks, summary, keep = citation
        indegree = (spark.table(ns + ".work_references").where(F.col("work_id") != F.col("referenced_work_id"))
                    .groupBy(F.col("referenced_work_id").alias("work_id"))
                    .agg(F.count("*").alias("subset_citations")))
        topics = spark.table(ns + ".topics").select(F.col("topic_id").alias("primary_topic_id"),
                                                     F.col("display_name").alias("primary_topic"), "field_name")
        works = spark.table(ns + ".works").select("work_id", "title", "publication_year", "cited_by_count",
                                                  "primary_topic_id", F.lit(True).alias("in_subset"))
        top = (ranks.select(typed_id(F.col("id"), "W").alias("work_id"), F.col("rank").alias("pagerank"))
               .orderBy(F.desc("pagerank"), "work_id").limit(keep)
               .join(works, "work_id", "left")
               .join(topics, "primary_topic_id", "left").join(indegree, "work_id", "left")
               .fillna(False, ["in_subset"]).fillna(0, ["subset_citations"])
               .withColumn("rank_position", F.row_number().over(Window.orderBy(F.desc("pagerank"), "work_id")))
               .withColumn("scope", F.lit(summary["scope"])))
        save(spark, top, ns + ".graph_citation_rank",
             output_id("citation", {"scope": summary["scope"], "keep": keep}))
        created.append("graph_citation_rank")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.control")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.control.derived
              (schema_name STRING, table_name STRING, snapshot_id BIGINT, code_version STRING, created_at TIMESTAMP)
              USING iceberg""")
    rows = []
    for table in created:
        snapshot = spark.sql(f"SELECT snapshot_id FROM {ns}.{table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
        rows.append((ns.split(".")[1], table, snapshot, code_version))
    if rows:
        pending = "graph_publication_" + uuid4().hex
        (spark.createDataFrame(rows, "schema_name STRING, table_name STRING, snapshot_id BIGINT, code_version STRING")
         .withColumn("created_at", F.current_timestamp()).createOrReplaceTempView(pending))
        try:
            spark.sql(f"""MERGE INTO lake.control.derived d USING {pending} p
                       ON d.schema_name = p.schema_name AND d.table_name = p.table_name
                          AND d.snapshot_id = p.snapshot_id AND d.code_version = p.code_version
                       WHEN NOT MATCHED THEN INSERT *""")
        finally:
            spark.catalog.dropTempView(pending)
    return created


def run(spark, schema, graph, label, output, checkpoint="reliable", every=3, max_iter=30, tol=1e-4,
        checkpoint_dir=None, citation_scope="induced", write=False, code_version="unspecified",
        top_citations=5000, partitions=None, top_nodes=60, top_edges=400):
    from pyspark.sql import functions as F
    if not re.fullmatch(r"run_[a-z][a-z0-9_]{0,47}", schema):
        raise ValueError("Use a versioned run schema")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,60}", label):
        raise ValueError("Unsafe experiment label")
    if graph not in ("collaboration", "citation", "all"):
        raise ValueError("graph must be collaboration, citation or all")
    if not spark.table("lake.control.publications").where(F.col("schema_name") == schema).limit(1).count():
        raise ValueError("Graph input schema has not passed publication gate")
    if checkpoint == "reliable":
        if not checkpoint_dir:
            raise ValueError("Reliable checkpoints need --checkpoint-dir on shared storage")
        spark.sparkContext.setCheckpointDir(checkpoint_dir.rstrip("/") + "/" + label)
    ns = "lake." + schema
    out_dir = Path(output)
    out_dir.mkdir(parents=True, exist_ok=True)
    results = {}
    common = dict(max_iter=max_iter, tol=tol, checkpoint=checkpoint, every=every, partitions=partitions)
    meta = {"schema": schema, "application_id": spark.sparkContext.applicationId,
            "executor_instances": spark.sparkContext.getConf().get("spark.executor.instances", "local-or-unspecified"),
            "executor_cores": spark.sparkContext.getConf().get("spark.executor.cores", "unspecified"),
            "executor_memory": spark.sparkContext.getConf().get("spark.executor.memory", "unspecified"),
            "adaptive": spark.conf.get("spark.sql.adaptive.enabled")}
    if graph in ("collaboration", "all"):
        edges, nodes = collaboration_graph(spark, ns)
        ranks, history, summary = pagerank(spark, edges, nodes, label + "_collab", **common)
        results["collaboration"] = (ranks, summary, history)
    if graph in ("citation", "all"):
        edges, nodes = citation_graph(spark, ns, citation_scope)
        ranks, history, summary = pagerank(spark, edges, nodes, label + "_cite", **common)
        summary["scope"] = citation_scope
        results["citation"] = (ranks, summary, history)
    with (out_dir / (label + ".jsonl")).open("a", encoding="utf-8") as stream:
        for name, (ranks, summary, history) in results.items():
            for record in history:
                stream.write(json.dumps({**meta, **record, "graph": name}) + "\n")
    report = {}
    for name, (ranks, summary, _h) in results.items():
        plan = summary.pop("iteration_plan")
        if plan:
            (out_dir / f"{label}_{name}.plan.txt").write_text(plan, encoding="utf-8")
        report[name] = {**meta, **summary}
        top = ranks.orderBy(F.desc("rank"), "id").limit(10).collect()
        report[name]["top10"] = [{"id": r["id"], "rank": r["rank"]} for r in top]
    if write:
        collab = results.get("collaboration")
        citation = results.get("citation")
        report["created_tables"] = write_outputs(
            spark, ns, collab and (collab[0], collab[1]), citation and (citation[0], citation[1], top_citations),
            {"nodes": top_nodes, "edges": top_edges}, code_version, common)
    (out_dir / (label + ".summary.json")).write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return report


def main():
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", required=True)
    parser.add_argument("--graph", choices=["collaboration", "citation", "all"], default="all")
    parser.add_argument("--label", required=True)
    parser.add_argument("--output", default="/evidence")
    parser.add_argument("--checkpoint", choices=["none", "local", "reliable"], default="reliable")
    parser.add_argument("--every", type=int, default=3, help="Checkpoint every N iterations")
    parser.add_argument("--max-iter", type=int, default=30)
    parser.add_argument("--tol", type=float, default=1e-4, help="L1 convergence threshold; 0 = fixed iterations")
    parser.add_argument("--partitions", type=int, help="Partitions for edges/ranks; default spark.sql.shuffle.partitions")
    parser.add_argument("--checkpoint-dir", default="s3a://results/checkpoints")
    parser.add_argument("--citation-scope", choices=["induced", "open"], default="induced")
    parser.add_argument("--write", action="store_true", help="Create derived Gold tables in the run namespace")
    parser.add_argument("--code-version", default="unspecified")
    parser.add_argument("--top-citations", type=int, default=5000)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("openalex-graph").getOrCreate()
    try:
        report = run(spark, args.schema, args.graph, args.label, args.output, args.checkpoint, args.every,
                     args.max_iter, args.tol, args.checkpoint_dir, args.citation_scope, args.write,
                     args.code_version, args.top_citations, args.partitions)
        print(json.dumps({k: {kk: vv for kk, vv in v.items() if kk != "top10"} if isinstance(v, dict) else v
                          for k, v in report.items()}, indent=2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
