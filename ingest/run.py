"""Locked manifest -> verified local gzip -> immutable S3/MinIO raw objects.

Requires size plus upstream record count OR known SHA256. Hash is computed locally.
Conditional single PUT supports objects <=5GB.
Retries transient transfer errors; integrity/manifest errors fail immediately.
"""
import argparse
import json
from pathlib import Path
import random
import re
import time
import urllib.error
import hashlib
from ingest.download import stage_object


def retry(operation, attempts=4, sleep=time.sleep):
    import botocore.exceptions
    if attempts < 1:
        raise ValueError("attempts must be positive")
    for attempt in range(attempts):
        try:
            return operation()
        except urllib.error.HTTPError as exc:
            if exc.code not in (408, 429, 500, 502, 503, 504) or attempt == attempts-1:
                raise
            sleep(min(2**attempt, 16) + random.random())
        except botocore.exceptions.ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if status not in (408, 429, 500, 502, 503, 504) or attempt == attempts-1:
                raise
            sleep(min(2**attempt, 16) + random.random())
        except (TimeoutError, ConnectionError, urllib.error.URLError,
                botocore.exceptions.EndpointConnectionError,
                botocore.exceptions.ConnectionClosedError):
            if attempt == attempts-1:
                raise
            sleep(min(2**attempt, 16) + random.random())


def validate_inventory(manifest):
    if not manifest.get("snapshot") or not manifest.get("objects"):
        raise ValueError("snapshot and frozen objects required")
    seen = set()
    for obj in manifest["objects"]:
        if obj["entity"] not in ("works", "authors", "institutions", "topics"):
            raise ValueError("Unknown entity")
        key = obj["key"]
        if not re.fullmatch(r"[a-zA-Z0-9_./=-]+\.gz", key) or ".." in key.split("/") or key.startswith("/"):
            raise ValueError("Unsafe object key")
        if key in seen:
            raise ValueError("Duplicate object key")
        seen.add(key)
        if not isinstance(obj["size"], int) or not 0 < obj["size"] <= 5_000_000_000:
            raise ValueError("Object must be 1 byte..5GB for single conditional PUT")
        if obj.get("sha256") is not None and not re.fullmatch(r"[a-f0-9]{64}", obj["sha256"]):
            raise ValueError("Invalid SHA256")
        count = obj.get("record_count")
        if count is not None and (not isinstance(count, int) or isinstance(count, bool) or count < 0):
            raise ValueError("Invalid record_count")
        if obj.get("sha256") is None and count is None:
            raise ValueError("Need upstream record_count when SHA256 is unavailable")


def source_fingerprint(obj):
    identity = {k: obj.get(k) for k in ("entity", "url", "size", "record_count", "source_manifest_sha256")}
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()


def existing_object(client, bucket, obj):
    from botocore.exceptions import ClientError
    try:
        head = client.head_object(Bucket=bucket, Key=obj["key"])
    except ClientError as exc:
        if str(exc.response["Error"]["Code"]) in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    metadata = head.get("Metadata", {})
    actual_hash = metadata.get("sha256", "")
    # Known hash permits safely recognizing objects written before source fingerprints.
    identity_ok = metadata.get("source_fingerprint") == source_fingerprint(obj) or (
        obj.get("sha256") is not None and actual_hash == obj["sha256"])
    if (head["ContentLength"] != obj["size"] or not re.fullmatch(r"[a-f0-9]{64}", actual_hash)
            or not identity_ok or (obj.get("sha256") and actual_hash != obj["sha256"])):
        raise ValueError("Immutable raw collision: " + obj["key"])
    count = metadata.get("record_count")
    if obj.get("record_count") is not None and count != str(obj["record_count"]):
        raise ValueError("Immutable raw record count collision")
    return {"sha256": actual_hash, **({"record_count": int(count)} if count is not None else {})}


def upload(client, bucket, obj, local):
    if existing_object(client, bucket, obj):
        return "skipped"
    metadata = {"sha256": obj["sha256"], "source_fingerprint": source_fingerprint(obj)}
    if obj.get("record_count") is not None:
        metadata["record_count"] = str(obj["record_count"])
    with open(local, "rb") as stream:
        client.put_object(Bucket=bucket, Key=obj["key"], Body=stream,
                          ContentLength=obj["size"], Metadata=metadata, IfNoneMatch="*")
    if existing_object(client, bucket, obj) is None:
        raise ValueError("Uploaded object missing")
    return "uploaded"


def ingest_object(client, bucket, obj, staging):
    found = retry(lambda: existing_object(client, bucket, obj))
    if found is not None:
        return {**obj, **found}, "skipped"  # No HTTP GET or staging allocation.
    path = (Path(staging) / obj["key"]).resolve()
    if not path.is_relative_to(Path(staging).resolve()):
        raise ValueError("Unsafe staging path")
    checked = retry(lambda: stage_object(obj["url"], path, obj["size"], obj.get("sha256"), obj.get("record_count")))
    completed = {**obj, "sha256": checked["sha256"]}
    # Keep optional upstream count unchanged: it participates in source identity.
    status = retry(lambda: upload(client, bucket, completed, path))
    path.unlink()
    return completed, status


def main():
    import boto3
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--bucket", default="raw")
    parser.add_argument("--staging", default="/staging")
    parser.add_argument("--output", required=True, help="Resolved pipeline manifest, write only after all uploads")
    args = parser.parse_args()
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    validate_inventory(manifest)
    client = boto3.client("s3", endpoint_url=args.endpoint)
    resolved = {"snapshot": manifest["snapshot"], "objects": [], "entities": {}}
    for obj in manifest["objects"]:
        completed, status = ingest_object(client, args.bucket, obj, args.staging)
        uri = f"s3a://{args.bucket}/{obj['key']}"
        resolved["objects"].append({**completed, "uri": uri})
        resolved["entities"].setdefault(obj["entity"], []).append(uri)
        print(json.dumps({"key": obj["key"], "status": status, "bytes": obj["size"]}))
    target = Path(args.output)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(resolved, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
