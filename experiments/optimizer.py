"""Rule-based join optimizer: choose the join strategy and Spark settings from table statistics.

Every rule comes from a measurement of the dense_001 session, and every decision carries its reason:
  * storage-partitioned join when both sides are bucketed on the join key with the same bucket count:
    rows of one key already sit in the same bucket on both sides, so neither side is shuffled;
  * broadcast a side with at most BROADCAST_ROWS rows and BROADCAST_LIMIT bytes on disk; the row limit keeps
    the in-memory hash table small for the driver (broadcasting institutions: -15.5%);
  * otherwise a shuffle join with AQE coalescing and initial partitions sized to the data and the slots
    (886 tasks of about 1 MB each: AQE was -59.9%);
  * suggest a separate salting experiment when one institution dominates the input;
  * spark.locality.wait=0 at launch when a scanned table has fewer files than executor slots: one task then
    holds most of the shuffle output and delay scheduling keeps the next stage on it (1.60x -> 3.58x).
Statistics come from Iceberg metadata (file count, bytes, records, partition spec); no data is scanned.
"""
from dataclasses import dataclass
import math
import re

MB = 1024 * 1024
BROADCAST_LIMIT = 64 * MB
BROADCAST_ROWS = 1_000_000
TARGET_PARTITION = 64 * MB
PARTITIONS_PER_SLOT = 4
MAX_PARTITIONS = 200
SALT_SHARE = 0.25
SPJ_CONF = {
    "spark.sql.sources.v2.bucketing.enabled": "true",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
    "spark.sql.requireAllClusterKeysForCoPartition": "false",
    "spark.sql.iceberg.planning.preserve-data-grouping": "true",
}


@dataclass(frozen=True)
class TableStats:
    name: str
    rows: int
    bytes: int
    files: int
    buckets: tuple = ()  # ((column, bucket count), ...) taken from the partition spec
    can_broadcast: bool = True

    def bucket_count(self, column):
        return dict(self.buckets).get(column)


def parse_buckets(transforms):
    """['bucket(16, work_id)', 'publication_year'] -> (('work_id', 16),)"""
    found = []
    for text in transforms:
        match = re.fullmatch(r"\s*bucket\((\d+),\s*([A-Za-z_]\w*)\)\s*", text or "")
        if match:
            found.append((match.group(2), int(match.group(1))))
    return tuple(found)


def bucket_count(slots):
    """Buckets for a co-partitioned layout: a power of two with about PARTITIONS_PER_SLOT tasks per slot."""
    return 2 ** max(1, math.ceil(math.log2(max(1, slots) * PARTITIONS_PER_SLOT)))


def join_strategy(left, right, key):
    pair = f"{left.name} x {right.name} on {key}"
    buckets = left.bucket_count(key)
    if buckets and buckets == right.bucket_count(key):
        return {"join": pair, "key": key, "strategy": "storage_partitioned",
                "reason": f"both sides are bucketed by {key} into {buckets} buckets: join bucket by bucket, no shuffle"}
    eligible = [table for table in (left, right)
                if table.can_broadcast and table.rows <= BROADCAST_ROWS and table.bytes <= BROADCAST_LIMIT]
    if eligible:
        small = min(eligible, key=lambda table: (table.rows, table.bytes))
        return {"join": pair, "key": key, "strategy": "broadcast", "broadcast": small.name,
                "reason": f"{small.name} has {small.rows:,} rows and {small.bytes / MB:.1f} MB on disk "
                          f"(limits {BROADCAST_ROWS:,} rows, {BROADCAST_LIMIT // MB} MB): send it to every executor "
                          "and skip one shuffle"}
    return {"join": pair, "key": key, "strategy": "shuffle",
            "reason": f"no eligible side fits the broadcast limits ({BROADCAST_ROWS:,} rows, {BROADCAST_LIMIT // MB} MB) "
                      "and the sides are not co-bucketed: shuffle both sides, AQE merges small partitions"}


def advise(joins, scanned, slots, hot_key_share=0.0):
    """joins: [(left TableStats, right TableStats, key)], scanned: every TableStats the query reads.

    Returns the join decisions, SQL settings to apply at runtime, scheduler settings that only take effect
    at application launch, and the reason for each choice.
    """
    if slots < 1:
        raise ValueError("slots must be positive")
    decisions = [join_strategy(left, right, key) for left, right, key in joins]
    input_bytes = sum(table.bytes for table in scanned)
    partitions = min(MAX_PARTITIONS, max(PARTITIONS_PER_SLOT * slots, math.ceil(input_bytes / TARGET_PARTITION)))
    sql = {"spark.sql.adaptive.enabled": "true",
           "spark.sql.adaptive.coalescePartitions.enabled": "true",
           "spark.sql.adaptive.skewJoin.enabled": "true",
           "spark.sql.adaptive.advisoryPartitionSizeInBytes": str(TARGET_PARTITION),
           "spark.sql.shuffle.partitions": str(partitions),
           "spark.sql.autoBroadcastJoinThreshold": "-1"}
    reasons = [f"{partitions} initial shuffle partitions for {input_bytes / MB:.0f} MB of input on {slots} executor slots "
               f"(at least {PARTITIONS_PER_SLOT} per slot, about {TARGET_PARTITION // MB} MB each); AQE merges small ones"]
    reasons.append("automatic broadcast off: only the joins chosen above are broadcast, through join hints")
    if any(d["strategy"] == "storage_partitioned" for d in decisions):
        sql.update(SPJ_CONF)
        reasons.append("storage-partitioned join enabled: Iceberg reports the bucket layout to Spark")
    manual_actions = []
    if hot_key_share >= SALT_SHARE and any(key == "institution_id" for _, _, key in joins):
        manual_actions.append(f"Hottest institution holds {hot_key_share:.1%} of the input. "
                              "Compare salting separately with benchmark --variant salt.")
    launch = {}
    few = [table.name for table in scanned if table.files < slots]
    if few:
        launch["spark.locality.wait"] = "0"
        reasons.append(f"{', '.join(few)} has fewer files than the {slots} executor slots: one task would hold most of "
                       "the shuffle output and delay scheduling would keep the next stage on it")
    return {"decisions": decisions, "sql_conf": sql, "launch_conf": launch, "reasons": reasons,
            "manual_actions": manual_actions,
            "slots": slots, "input_bytes": input_bytes, "hot_key_share": hot_key_share}


def partition_transforms(spark, table):
    """Partition transforms of an Iceberg table, read from DESCRIBE TABLE (no data scan)."""
    transforms, inside = [], False
    for row in spark.sql(f"DESCRIBE TABLE {table}").collect():
        name = (row["col_name"] or "").strip()
        if name == "# Partitioning":
            inside = True
            continue
        if inside:
            if not name or name.startswith("#"):
                break
            if name.startswith("Part "):
                transforms.append((row["data_type"] or "").strip())
    return transforms


def table_stats(spark, table, name=None):
    """Rows, bytes and files from the Iceberg files metadata table, plus bucket transforms."""
    row = spark.sql(f"SELECT count(*) AS files, coalesce(sum(file_size_in_bytes), 0) AS bytes, "
                    f"coalesce(sum(record_count), 0) AS records FROM {table}.files").first()
    return TableStats(name or table.split(".")[-1], int(row["records"]), int(row["bytes"]), int(row["files"]),
                      parse_buckets(partition_transforms(spark, table)))
