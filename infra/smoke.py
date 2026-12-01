"""Real ingestion S3 -> Spark -> Iceberg/JDBC/Postgres -> Trino roundtrip."""
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import time
import urllib.request
import uuid
import boto3
from pyspark.sql import SparkSession
from ingest.run import upload, ingest_object
from pipeline import pipeline


def query(sql):
    request = urllib.request.Request("http://trino:8080/v1/statement", data=sql.encode(),
                                     headers={"X-Trino-User": "student"})
    rows = []
    deadline = time.monotonic()+120
    while True:
        with urllib.request.urlopen(request, timeout=30) as response:
            page = json.load(response)
        if "error" in page:
            raise RuntimeError(page["error"]["message"])
        rows.extend(page.get("data", []))
        if "nextUri" not in page:
            return rows
        if time.monotonic() > deadline:
            raise TimeoutError("Trino query timeout")
        request = urllib.request.Request(page["nextUri"], headers={"X-Trino-User": "student"})
        time.sleep(0.1)


def main():
    client = boto3.client("s3", endpoint_url="http://minio:9000")
    name = "s" + uuid.uuid4().hex[:12]
    with tempfile.TemporaryDirectory() as root:
        path = Path(root) / "sample.gz"
        path.write_bytes(gzip.compress(b'{"id":1}\n{"id":2}\n{"id":3}\n'))
        obj = {"entity":"works", "key": f"smoke/{name}.gz", "size": path.stat().st_size,
               "record_count":3, "url":path.as_uri()}
        completed, status = ingest_object(client, "raw", obj, Path(root)/"staging")
        assert status == "uploaded" and len(completed["sha256"]) == 64
    # Original source is gone: successful skip proves no second source download.
    _, status = ingest_object(client, "raw", obj, "/tmp/unused-smoke-stage")
    assert status == "skipped"
    spark = SparkSession.builder.appName("storage-serving-smoke").getOrCreate()
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.smoke")
        source = spark.read.schema("id BIGINT").json(f"s3a://raw/{obj['key']}")
        source.writeTo("lake.smoke."+name).using("iceberg").tableProperty("format-version", "2").create()
        assert spark.table("lake.smoke."+name).count() == 3
        manifest = {"snapshot": "synthetic-integration-"+name, "objects": [], "entities": {}}
        works = [json.loads(line) for line in Path("tests/fixtures/works.jsonl").read_text().splitlines()]
        entities = {
            "works": [w for w in works if w.get("publication_year")],
            "institutions": [{"id": "I1", "country_code": "VN"}, {"id": "I2", "country_code": "US"}],
            "topics": [{"id": f"T{i}", "field": {"id": "https://openalex.org/fields/17", "display_name": "Computer Science"}} for i in (1, 2)],
        }
        with tempfile.TemporaryDirectory() as root:
            for entity, records in entities.items():
                path = Path(root)/(entity+".gz")
                path.write_bytes(gzip.compress("\n".join(json.dumps(r) for r in records).encode(), mtime=0))
                obj = {"entity": entity, "key": f"smoke/{name}/{entity}.gz", "size": path.stat().st_size,
                       "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
                upload(client, "raw", obj, path)
                uri = "s3a://raw/"+obj["key"]
                manifest["objects"].append({**obj, "uri": uri})
                manifest["entities"][entity] = [uri]
        published = pipeline(spark, manifest, "smoke_"+name, "synthetic-smoke")
    finally:
        spark.stop()
    deadline = time.monotonic()+120
    while True:
        try:
            with urllib.request.urlopen("http://trino:8080/v1/info", timeout=5) as response:
                if not json.load(response).get("starting", True):
                    break
        except (OSError, ValueError):
            pass
        if time.monotonic() > deadline:
            raise TimeoutError("Trino not ready")
        time.sleep(1)
    rows = query(f"SELECT count(*), sum(id) FROM iceberg.smoke.{name}")
    assert rows == [[3, 6]], rows
    schema = published["schema"].split(".")[1]
    assert query(f"SELECT shared_works FROM iceberg.{schema}.gold_04_collaboration") == [[1]]
    report = {"status": "passed", "stack": "S3A raw -> Spark 3.5.7 -> Iceberg 1.8.1 JDBC/Postgres -> Trino 476",
              "rows": rows, "table": "iceberg.smoke."+name,
              "published_schema": schema,
              "limitation": "Synthetic single-machine smoke, not distributed scalability/fault evidence"}
    Path("results/local/storage-smoke.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
