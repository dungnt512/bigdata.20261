"""Profile an OpenAlex snapshot manifest and probe relationship density cheaply.

Metadata pass: every Works file in the public manifest has ``content_length`` and
``record_count``; their ratio (compressed bytes/record) is grouped into strata.

Probe pass (optional, bounded): an HTTP range GET reads only the first N bytes of
a few seeded files per stratum. The gzip prefix is decompressed, complete JSON
lines are parsed and we measure how many works carry institutions, references and
institution pairs. Total probe traffic = strata x files x N bytes.

The result justifies the ``--strategy dense`` threshold used by ``ingest.lock``.
It is evidence about the files probed, not a census of the snapshot.
"""
import argparse
import collections
import hashlib
import json
import statistics
import urllib.request
import zlib
from pathlib import Path
from urllib.parse import quote, urlparse

MANIFEST_URL = "https://openalex.s3.amazonaws.com/data/jsonl/works/manifest.json"
EDGES = (0.0, 1000.0, 1500.0, 2000.0, float("inf"))


def https_url(s3_url):
    parsed = urlparse(s3_url)
    if parsed.scheme != "s3" or parsed.netloc != "openalex":
        raise ValueError("Expected public s3://openalex source")
    return "https://openalex.s3.amazonaws.com/" + quote(parsed.path.lstrip("/"), safe="/=._-")


def file_rows(doc):
    rows = []
    for entry in doc.get("files", doc.get("entries", [])):
        meta = entry["meta"]
        size, count = meta.get("content_length"), meta.get("record_count")
        if isinstance(size, int) and isinstance(count, int) and size > 0 and count > 0:
            rows.append({"url": entry["url"], "size": size, "records": count, "bytes_per_record": size / count})
    if not rows:
        raise ValueError("Manifest has no usable file entries")
    return rows


def stratum(bytes_per_record, edges=EDGES):
    for low, high in zip(edges, edges[1:]):
        if low <= bytes_per_record < high:
            return f"{low:g}-{high:g}" if high != float("inf") else f">={low:g}"
    raise ValueError("bytes_per_record outside strata")


def summarize(rows, edges=EDGES):
    groups = collections.OrderedDict((stratum(low + 1e-9, edges), {"files": 0, "bytes": 0, "records": 0})
                                     for low in edges[:-1])
    for row in rows:
        group = groups[stratum(row["bytes_per_record"], edges)]
        group["files"] += 1
        group["bytes"] += row["size"]
        group["records"] += row["records"]
    for group in groups.values():
        group["bytes_per_record"] = group["bytes"] / group["records"] if group["records"] else None
    return groups


def choose_probes(rows, per_stratum, seed, edges=EDGES, min_records=10000):
    """Seeded, order-independent choice of probe files per stratum."""
    chosen = []
    by_stratum = collections.defaultdict(list)
    for row in rows:
        if row["records"] >= min_records:
            by_stratum[stratum(row["bytes_per_record"], edges)].append(row)
    for name in sorted(by_stratum):
        ranked = sorted(by_stratum[name], key=lambda r: (hashlib.sha256(f"{seed}:{r['url']}".encode()).digest(), r["url"]))
        chosen.extend(dict(row, stratum=name) for row in ranked[:per_stratum])
    return chosen


def parse_prefix(blob):
    """Decompress a gzip prefix and parse complete JSON lines; drop the truncated tail."""
    data = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(blob)
    records = []
    for line in data.split(b"\n")[:-1]:
        try:
            records.append(json.loads(line))
        except ValueError:
            continue
    return records, len(data)


def institutions_of(work):
    return {i.get("id") for a in (work.get("authorships") or []) for i in (a.get("institutions") or []) if i.get("id")}


def relationship_stats(records):
    if not records:
        raise ValueError("No complete records in probe")
    n = len(records)
    inst = [len(institutions_of(w)) for w in records]
    refs = [len(w.get("referenced_works") or []) for w in records]
    return {"parsed_records": n,
            "with_institution": sum(1 for k in inst if k >= 1) / n,
            "with_two_institutions": sum(1 for k in inst if k >= 2) / n,
            "institution_pairs_per_1k_works": 1000 * sum(k * (k - 1) // 2 for k in inst) / n,
            "references_mean": statistics.mean(refs),
            "references_median": statistics.median(refs),
            "with_references": sum(1 for r in refs if r) / n,
            "top_types": collections.Counter(w.get("type") for w in records).most_common(3)}


def fetch_prefix(url, nbytes, timeout=120):
    request = urllib.request.Request(url, headers={"Range": f"bytes=0-{nbytes - 1}"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read(nbytes)


def spearman(xs, ys):
    def ranks(values):
        order = sorted(range(len(values)), key=lambda i: values[i])
        result = [0.0] * len(values)
        for position, index in enumerate(order):
            result[index] = float(position)
        return result
    if len(xs) < 3:
        return None
    rx, ry = ranks(xs), ranks(ys)
    mx, my = statistics.mean(rx), statistics.mean(ry)
    cov = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    var = (sum((a - mx) ** 2 for a in rx) * sum((b - my) ** 2 for b in ry)) ** 0.5
    return cov / var if var else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", help="Local works manifest.json; default downloads the public one")
    parser.add_argument("--probe-per-stratum", type=int, default=0)
    parser.add_argument("--probe-bytes", type=int, default=4 * 1024 * 1024)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 0 <= args.probe_per_stratum <= 10 or not 65536 <= args.probe_bytes <= 32 * 1024 * 1024:
        raise ValueError("Probe budget: 0..10 files per stratum, 64 KiB..32 MiB each")
    if args.manifest:
        raw = Path(args.manifest).read_bytes()
    else:
        with urllib.request.urlopen(MANIFEST_URL, timeout=60) as source:
            raw = source.read()
    doc = json.loads(raw)
    rows = file_rows(doc)
    report = {"snapshot": doc.get("date"), "manifest_sha256": hashlib.sha256(raw).hexdigest(),
              "files": len(rows), "records": sum(r["records"] for r in rows), "bytes": sum(r["size"] for r in rows),
              "bytes_per_record_quantiles": [round(q) for q in statistics.quantiles([r["bytes_per_record"] for r in rows], n=20)],
              "strata": summarize(rows), "probes": []}
    for row in choose_probes(rows, args.probe_per_stratum, args.seed):
        blob = fetch_prefix(https_url(row["url"]), args.probe_bytes)
        records, json_bytes = parse_prefix(blob)
        report["probes"].append({"url": row["url"], "stratum": row["stratum"], "bytes_per_record": row["bytes_per_record"],
                                 "probe_compressed_bytes": len(blob), "probe_json_bytes": json_bytes,
                                 **relationship_stats(records)})
    if report["probes"]:
        x = [p["bytes_per_record"] for p in report["probes"]]
        report["spearman_vs_bytes_per_record"] = {
            key: spearman(x, [p[key] for p in report["probes"]])
            for key in ("with_institution", "with_two_institutions", "institution_pairs_per_1k_works", "references_mean")}
        report["probe_total_bytes"] = sum(p["probe_compressed_bytes"] for p in report["probes"])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("snapshot", "files", "records", "bytes")}))


if __name__ == "__main__":
    main()
