"""ConfigMap carrying the repository code, to run new code on an existing runtime image.

When a new image cannot be built or pushed, the driver pod mounts this ConfigMap
read-only at /app, so the image only supplies Python, Spark and the jars. Executors
keep the image's /app: pipeline, benchmark and graph use DataFrame expressions only
(no Python UDFs), so executors run JVM code. The ConfigMap name carries the source
digest (infra.source_version), which is also passed as --code-version.

  python -m infra.code_configmap > code.json   # then: kubectl apply -f code.json
"""
import argparse
import json
from pathlib import Path
from infra.source_version import digest, ignored, patterns, walk_files

# Code, SQL, specs, fixtures and the docs the test suite checks; build files stay out.
SUFFIXES = {".py", ".sql", ".json", ".jsonl", ".yaml", ".md"}
ROOT_FILES = {"pipeline.py", "README.md"}
SKIP_TOP = {".github"}
LIMIT = 900 * 1024  # Kubernetes rejects ConfigMaps above 1 MiB


def files(root="."):
    root = Path(root)
    rules = patterns(root / ".dockerignore")
    chosen = []
    for path in sorted(walk_files(root)):
        relative = path.relative_to(root).as_posix()
        nested = "/" in relative and relative.split("/")[0] not in SKIP_TOP
        wanted = relative in ROOT_FILES or (nested and path.suffix in SUFFIXES)
        if wanted and not ignored(relative, rules):
            chosen.append(relative)
    return chosen


def key(relative):
    return relative.replace("/", "--")


def items(root="."):
    return [{"key": key(relative), "path": relative} for relative in files(root)]


def configmap(root="."):
    version = digest(root)
    data = {key(relative): (Path(root) / relative).read_text(encoding="utf-8") for relative in files(root)}
    size = sum(len(v.encode()) for v in data.values())
    if size > LIMIT:
        raise ValueError(f"Code is {size} bytes; too large for one ConfigMap")
    return {"apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": "lake-code-" + version, "namespace": "lake", "labels": {"app": "lake-code"},
                         "annotations": {"lake/code-version": version, "lake/bytes": str(size)}},
            "data": data}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=".")
    args = parser.parse_args()
    print(json.dumps(configmap(args.root), ensure_ascii=False))


if __name__ == "__main__":
    main()
