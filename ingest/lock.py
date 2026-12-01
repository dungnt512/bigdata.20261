"""Read public snapshot manifests and freeze a bounded file inventory; NO data GETs."""
import argparse
import hashlib
import json
import math
from pathlib import Path
from urllib.parse import urlparse, quote
import urllib.request
from ingest.subset import select_partitions

ENTITIES = ("works", "institutions", "topics")


def objects_from_manifest(doc, entity, manifest_sha):
    entries = doc.get("files", doc.get("entries", []))
    if not entries:
        raise ValueError("No file entries in " + entity)
    objects = []
    for entry in entries:
        parsed = urlparse(entry["url"])
        if parsed.scheme != "s3" or parsed.netloc != "openalex":
            raise ValueError("Expected public s3://openalex source")
        source_key = parsed.path.lstrip("/")
        if not source_key.endswith(".gz") or "/"+entity+"/" not in "/"+source_key:
            raise ValueError("Unexpected entity file path")
        meta = entry["meta"]
        if meta.get("record_count") is None:
            raise ValueError("Upstream record_count required for hash-free ingestion")
        objects.append({"entity": entity, "key": f"openalex/{doc['date']}/{source_key}",
                        "url": "https://openalex.s3.amazonaws.com/"+quote(source_key, safe="/=._-"),
                        "size": meta["content_length"], "record_count": meta["record_count"],
                        "source_manifest_sha256": manifest_sha})
    return objects


def build(manifests, works_gb, max_total_gb, seed):
    if not math.isfinite(max_total_gb) or max_total_gb <= 0:
        raise ValueError("max-total-gb must be positive and finite")
    dates = {doc["date"] for doc in manifests.values()}
    if len(dates) != 1 or set(manifests) != set(ENTITIES):
        raise ValueError("Need Works/Institutions/Topics manifests from the same snapshot date")
    objects, provenance = [], {}
    for entity in ENTITIES:
        doc = manifests[entity]
        sha = hashlib.sha256(json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        provenance[entity] = {"sha256": sha, "hash_encoding": "canonical-json-sorted-compact", "date": doc["date"]}
        rows = objects_from_manifest(doc, entity, sha)
        if entity == "works":
            sizes = {row["key"]: row["size"] for row in rows}
            selected = set(select_partitions(list(sizes), seed, works_gb, sizes))
            rows = [row for row in rows if row["key"] in selected]
            if not rows:
                raise ValueError("No Works files fit budget")
        objects.extend(rows)
    total = sum(row["size"] for row in objects)
    if total > max_total_gb * 1_000_000_000:
        raise ValueError(f"Selected {total} compressed bytes exceeds total budget (including dimensions)")
    return {"snapshot": next(iter(dates)), "seed": seed, "selection": "seeded Works files + full Institutions/Topics",
            "source_manifests": provenance, "total_compressed_bytes": total, "objects": sorted(objects, key=lambda o:o["key"])}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--works-gb", type=float, required=True, help="Decimal compressed GB budget for Works only")
    parser.add_argument("--max-total-gb", type=float, required=True, help="Guardrail including dimension files")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--manifest-dir", type=Path, help="Use saved manifests instead of network")
    parser.add_argument("--output", type=Path, default=Path("data/locked.json"))
    args = parser.parse_args()
    manifests = {}
    for entity in ENTITIES:
        if args.manifest_dir:
            raw = (args.manifest_dir/(entity+".json")).read_bytes()
        else:
            with urllib.request.urlopen(f"https://openalex.s3.amazonaws.com/data/jsonl/{entity}/manifest.json", timeout=60) as source:
                raw = source.read()
        manifests[entity] = json.loads(raw)
    locked = build(manifests, args.works_gb, args.max_total_gb, args.seed)
    from ingest.run import validate_inventory
    validate_inventory(locked)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(locked, stream, indent=2)
    args.output.with_suffix(".sources.json").write_text(json.dumps(manifests, sort_keys=True), encoding="utf-8")
    print(json.dumps({"snapshot": locked["snapshot"], "files": len(locked["objects"]),
                      "compressed_bytes": locked["total_compressed_bytes"], "data_downloaded": False}))


if __name__ == "__main__":
    main()
