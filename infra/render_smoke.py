"""Generate local smoke config and random test password, never print credentials."""
from pathlib import Path
import secrets
import yaml


def main():
    data = next(yaml.safe_load_all(Path("infra/trino.yaml").read_text(encoding="utf-8")))["data"]
    root = Path("results/local/trino")
    (root / "catalog").mkdir(parents=True, exist_ok=True)
    for key in ("config.properties", "node.properties", "jvm.config", "iceberg.properties"):
        target = root / "catalog" / key if key == "iceberg.properties" else root / key
        value = data[key].replace("node-scheduler.include-coordinator=false", "node-scheduler.include-coordinator=true")
        target.write_text(value, encoding="utf-8")
    env = Path("data/smoke.env")
    env.parent.mkdir(exist_ok=True)
    if not env.exists():
        env.write_text("LAKE_TEST_PASSWORD=" + secrets.token_hex(24) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
