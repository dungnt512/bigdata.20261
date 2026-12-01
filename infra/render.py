"""Render project-specific Kubernetes templates and a local secret file."""
import argparse
import json
from pathlib import Path
import re
import secrets
from pipeline import namespace


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--registry", required=True, help="Registry path, e.g. ghcr.io/your-team")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--code-version", required=True)
    args = parser.parse_args()
    namespace(args.run_id)
    if not re.fullmatch(r"[a-zA-Z0-9_.:/-]+", args.registry):
        raise ValueError("Invalid registry path")
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+", args.code_version):
        raise ValueError("Invalid code version")
    root = Path("data/rendered")
    root.mkdir(parents=True, exist_ok=True)
    for source in Path("infra").glob("*.yaml"):
        if source.name.startswith("compose"):
            continue
        text = source.read_text(encoding="utf-8").replace("REPLACE_REGISTRY", args.registry.rstrip("/"))
        text = text.replace("REPLACE_COMMIT", args.code_version).replace("REPLACE_SNAPSHOT", args.run_id)
        text = text.replace("demo_001", args.run_id).replace("lake-pipeline-demo", "lake-pipeline-"+args.run_id.replace("_", "-"))
        (root / source.name).write_text(text, encoding="utf-8")
    secret = Path("data/lake-credentials.secret")
    if not secret.exists():
        values = {"PGUSER": "lake", "PGPASSWORD": secrets.token_hex(24),
                  "AWS_ACCESS_KEY_ID": "lake_team", "AWS_SECRET_ACCESS_KEY": secrets.token_hex(24),
                  "SUPERSET_SECRET_KEY": secrets.token_hex(48), "SUPERSET_ADMIN_PASSWORD": secrets.token_hex(24)}
        secret.write_text(json.dumps({"apiVersion": "v1", "kind": "Secret",
                    "metadata": {"name": "lake-credentials", "namespace": "lake"},
                    "type": "Opaque", "stringData": values}, indent=2), encoding="utf-8")
    print("Rendered templates in data/rendered; secret saved locally, not printed.")


if __name__ == "__main__":
    main()
