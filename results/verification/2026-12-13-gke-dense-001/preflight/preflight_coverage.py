"""Pre-flight: estimate DQ dimension coverage of a locked manifest before paying for a pipeline run.

Streams every Institutions/Topics file (IDs only, nothing saved) and parses the first
N MiB of each selected Works file, then reports the share of referenced institution and
topic IDs present in the dimension snapshots (what the pipeline gate requires >= 99%).
"""
import gzip
import json
import sys
import urllib.request
import zlib


def stream_ids(url):
    with urllib.request.urlopen(url, timeout=120) as response:
        with gzip.GzipFile(fileobj=response) as lines:
            for line in lines:
                if line.strip():
                    yield json.loads(line)["id"].rsplit("/", 1)[-1]


def prefix_records(url, nbytes):
    request = urllib.request.Request(url, headers={"Range": f"bytes=0-{nbytes - 1}"})
    with urllib.request.urlopen(request, timeout=120) as response:
        blob = response.read()
    text = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(blob)
    for line in text.split(b"\n")[:-1]:  # last line may be truncated
        if line.strip():
            yield json.loads(line)


def short(value):
    return value.rsplit("/", 1)[-1] if value else None


def main():
    locked = json.load(open(sys.argv[1], encoding="utf-8"))
    nbytes = int(sys.argv[2]) if len(sys.argv) > 2 else 8 * 1024 * 1024
    objects = locked["objects"]
    institutions, topics = set(), set()
    for obj in objects:
        if obj["entity"] == "institutions":
            institutions.update(stream_ids(obj["url"]))
        elif obj["entity"] == "topics":
            topics.update(stream_ids(obj["url"]))
    print("dimension ids", {"institutions": len(institutions), "topics": len(topics)}, flush=True)
    seen_inst, seen_topic, works = set(), set(), 0
    for obj in objects:
        if obj["entity"] != "works":
            continue
        for work in prefix_records(obj["url"], nbytes):
            works += 1
            for authorship in work.get("authorships") or []:
                for inst in authorship.get("institutions") or []:
                    if inst.get("id"):
                        seen_inst.add(short(inst["id"]))
            for topic in work.get("topics") or []:
                if topic.get("id"):
                    seen_topic.add(short(topic["id"]))
            if (work.get("primary_topic") or {}).get("id"):
                seen_topic.add(short(work["primary_topic"]["id"]))
    report = {"works_sampled": works,
              "institution_ids_referenced": len(seen_inst),
              "institution_coverage": len(seen_inst & institutions) / len(seen_inst) if seen_inst else None,
              "topic_ids_referenced": len(seen_topic),
              "topic_coverage": len(seen_topic & topics) / len(seen_topic) if seen_topic else None,
              "missing_institution_examples": sorted(seen_inst - institutions)[:10]}
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
