"""Parse Spark 3 event JSON lines (uncompressed, non-rolling logs).

Includes retry attempts to measure actual work. Peak memory is max over tasks,
not a sum; missing metrics are null, not invented zero measurements.
"""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import statistics


def extract(events):
    groups = defaultdict(set)
    starts = {}
    tasks = defaultdict(list)
    for event in events:
        if event["Event"] == "SparkListenerJobStart":
            group = (event.get("Properties") or {}).get("spark.jobGroup.id")
            if group:
                groups[group].update(event["Stage IDs"])
                for stage in event["Stage IDs"]:
                    starts[(group, stage)] = min(starts.get((group, stage), float("inf")), event.get("Submission Time", 0))
        elif event["Event"] == "SparkListenerTaskEnd":
            tasks[event["Stage ID"]].append(event)
    results = []
    for group, stages in groups.items():
        attempts = [e for stage in stages for e in tasks[stage]
                    if e.get("Task Info", {}).get("Launch Time", 0) >= starts[(group, stage)]]
        metrics = [e["Task Metrics"] for e in attempts if "Task Metrics" in e]
        durations = [e["Task Info"]["Finish Time"]-e["Task Info"]["Launch Time"] for e in attempts
                     if e.get("Task Info", {}).get("Finish Time", 0) > 0]
        median = statistics.median(durations) if durations else None
        result = {"job_group": group, "task_attempts": len(attempts),
                  "task_max_median": max(durations)/median if median else None,
                  "task_duration_median_ms": median,
                  "task_duration_max_ms": max(durations) if durations else None}
        for name, parent, key in (
            ("shuffle_remote_read_bytes", "Shuffle Read Metrics", "Remote Bytes Read"),
            ("shuffle_local_read_bytes", "Shuffle Read Metrics", "Local Bytes Read"),
            ("shuffle_write_bytes", "Shuffle Write Metrics", "Shuffle Bytes Written"),
            ("input_bytes", "Input Metrics", "Bytes Read")):
            values = [m[parent][key] for m in metrics if key in m.get(parent, {})]
            result[name] = sum(values) if values else None
        for name, key in (("disk_spill", "Disk Bytes Spilled"), ("memory_spill", "Memory Bytes Spilled")):
            values = [m[key] for m in metrics if key in m]
            result[name] = sum(values) if values else None
        peaks = [m["Peak Execution Memory"] for m in metrics if "Peak Execution Memory" in m]
        result["shuffle_read_bytes"] = (sum(result[name] or 0 for name in ("shuffle_remote_read_bytes", "shuffle_local_read_bytes"))
                                         if result["shuffle_remote_read_bytes"] is not None or result["shuffle_local_read_bytes"] is not None else None)
        result["peak_task_execution_memory"] = max(peaks) if peaks else None
        result["stages"] = {}
        for stage in stages:
            durations_stage = [e["Task Info"]["Finish Time"]-e["Task Info"]["Launch Time"] for e in attempts
                               if e["Stage ID"] == stage and e.get("Task Info", {}).get("Finish Time", 0) > 0]
            mid = statistics.median(durations_stage) if durations_stage else None
            result["stages"][stage] = {"task_attempts": len(durations_stage),
                 "max_median": max(durations_stage)/mid if mid else None}
        results.append(result)
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("event_log")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    with open(args.event_log, encoding="utf-8") as source:
        results = extract(json.loads(line) for line in source if line.strip())
    Path(args.output).write_text(json.dumps(results, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
