"""Fail if comparable configurations produced different aggregate results."""
import argparse
import json
from pathlib import Path
import statistics


def compare(paths):
    groups = {}
    for path in paths:
        for line in Path(path).read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            groups.setdefault(row["label"], []).append(row)
    signatures = {(r["digest"], r["input_rows"], r["percent"], r.get("workload", "country"), r.get("schema"), r.get("year"))
                  for rows in groups.values() for r in rows}
    if len(signatures) != 1:
        raise ValueError("Results/input differ; compare only same-data configurations")
    return {label: {"runs": len(rows), "median_seconds": statistics.median(r["seconds"] for r in rows),
                    "min_seconds": min(r["seconds"] for r in rows), "max_seconds": max(r["seconds"] for r in rows)}
            for label, rows in groups.items()}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="+")
    args = parser.parse_args()
    print(json.dumps(compare(args.files), indent=2))
