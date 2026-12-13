"""Content digest of the Docker build context: image tag and pipeline --code-version.

The working copy carries no git metadata, so the version is derived from the files
Docker copies (.dockerignore applied): same sources -> same identifier, and a
published run can be traced back to exact code. Prints e.g. ``src-3f9c2a71d0``.
"""
import argparse
import fnmatch
import hashlib
import os
from pathlib import Path


def walk_files(root):
    """Files below root. Follows directory symlinks and skips '..*' entries, so a
    Kubernetes ConfigMap mount (symlinks into a '..<timestamp>' dir) reads like a checkout."""
    for dirpath, dirnames, filenames in os.walk(root, followlinks=True):
        dirnames[:] = sorted(d for d in dirnames if not d.startswith(".."))
        for name in sorted(filenames):
            if not name.startswith(".."):
                yield Path(dirpath) / name


def patterns(ignore_file):
    path = Path(ignore_file)
    if not path.exists():
        return []
    return [line.strip().rstrip("/") for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith(("#", "!"))]


def ignored(relative, rules):
    """Docker-like: a rule matching any leading directory excludes everything below it."""
    parts = relative.split("/")
    prefixes = ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]
    for rule in rules:
        for prefix in prefixes:
            if rule.startswith("**/"):
                if fnmatch.fnmatchcase(prefix.rsplit("/", 1)[-1], rule[3:]):
                    return True
            elif fnmatch.fnmatchcase(prefix, rule):
                return True
    return False


def digest(root=".", ignore_file=".dockerignore", length=10):
    root = Path(root)
    rules = patterns(root / ignore_file)
    entries = []
    for path in sorted(walk_files(root)):
        relative = path.relative_to(root).as_posix()
        if not ignored(relative, rules):
            # Normalise line endings so Windows and Linux checkouts give one version.
            data = path.read_bytes().replace(b"\r\n", b"\n")
            entries.append(relative + "\0" + hashlib.sha256(data).hexdigest())
    if not entries:
        raise ValueError("Empty build context")
    return "src-" + hashlib.sha256("\n".join(entries).encode()).hexdigest()[:length]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=".")
    args = parser.parse_args()
    print(digest(args.root))


if __name__ == "__main__":
    main()
