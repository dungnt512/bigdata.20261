"""Verify complete gzip files before atomic publication to local immutable raw storage.

This CLI stages files on disk. Upload the verified manifest/files to object storage
with a separate job; this module does not claim to implement an S3 atomic rename.
"""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import tempfile
import urllib.request


def digest(path):
    result = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


def validate(path, size, sha256=None, record_count=None):
    actual_hash = digest(path)
    if path.stat().st_size != size or (sha256 is not None and actual_hash != sha256):
        raise ValueError("Source size or SHA256 mismatch")
    with gzip.open(path, "rb") as stream:
        records = sum(1 for line in stream if line.strip())  # EOF validates gzip CRC/trailer.
    if record_count is not None and records != record_count:
        raise ValueError("Source record_count mismatch")
    return {"sha256": actual_hash, "record_count": records}


def stage_object(url, destination, size, sha256=None, record_count=None):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        return {"status": "skipped", **validate(destination, size, sha256, record_count)}
    descriptor, temporary = tempfile.mkstemp(dir=destination.parent, suffix=".part")
    try:
        with os.fdopen(descriptor, "wb") as output, urllib.request.urlopen(url, timeout=60) as source:
            count = 0
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                count += len(chunk)
                if count > size:
                    raise ValueError("Download exceeds declared size")
                output.write(chunk)
        checked = validate(Path(temporary), size, sha256, record_count)
        # Hard link publishes without replacing an existing immutable object.
        try:
            os.link(temporary, destination)
        except FileExistsError:
            validate(destination, size, checked["sha256"], checked["record_count"])
        return {"status": "downloaded", **checked}
    finally:
        Path(temporary).unlink(missing_ok=True)


def download(url, destination, size, sha256=None, record_count=None):
    return stage_object(url, destination, size, sha256, record_count)["status"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--raw", type=Path, default=Path("data/raw"))
    args = parser.parse_args()
    root = args.raw.resolve()
    for entry in json.loads(args.manifest.read_text(encoding="utf-8")):
        destination = (root / entry["key"]).resolve()
        if not destination.is_relative_to(root) or destination == root:
            raise ValueError("Unsafe manifest key")
        print(entry["key"], download(entry["url"], destination, entry["size"], entry["sha256"]))


if __name__ == "__main__":
    main()
