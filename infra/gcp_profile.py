"""Local manifest adaptation only. Does not create Google Cloud resources."""
import argparse
from pathlib import Path
import yaml


def transform(documents, minio_gib=100):
    if minio_gib < 20:
        raise ValueError("MinIO volume must be at least 20 GiB")
    for doc in documents:
        kind = doc["kind"]
        if kind == "PersistentVolumeClaim":
            doc["spec"]["storageClassName"] = "lake-standard"
            if doc["metadata"]["name"] == "minio-data":
                doc["spec"]["resources"]["requests"]["storage"] = f"{minio_gib}Gi"
        if kind in ("Deployment", "Job"):
            pod = doc["spec"]["template"]["spec"]
            pod["nodeSelector"] = {"lake-role": "core"}
            if kind == "Deployment" and doc["metadata"]["name"] == "trino-worker":
                doc["spec"]["replicas"] = 1
            if kind == "Job":
                for container in pod["containers"]:
                    name = doc["metadata"]["name"]
                    if name.startswith("lake-pipeline-"):
                        image = container["image"]
                        # Preserve versioned schema from render.py; replace the inline submit.
                        import re
                        command = " ".join(container["args"])
                        run_id = re.search(r"--run-id\s+(\S+)", command).group(1)
                        code = re.search(r"--code-version\s+(\S+)", command).group(1)
                        container["command"] = ["python", "-m", "infra.launch"]
                        container["args"] = ["pipeline", "--manifest", "/input/manifest.json", "--run-id", run_id, "--code-version", code]
                        container.setdefault("env", []).append({"name": "LAKE_IMAGE", "value": image})
                    if name.startswith(("lake-pipeline-", "lake-benchmark-")):
                        env = {entry["name"]: entry for entry in container.get("env", [])}
                        for key, value in {
                            "SPARK_WORKERS": "1",
                            "SPARK_EXECUTOR_NODE_ROLE": "worker",
                            "SPARK_EXECUTOR_POD_TEMPLATE": "/app/infra/gcp-executor.yaml",
                        }.items():
                            env[key] = {"name": key, "value": value}
                        container["env"] = list(env.values())
        yield doc


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/rendered")
    parser.add_argument("--output", default="data/gcp")
    parser.add_argument("--minio-gib", type=int, default=100)
    args = parser.parse_args()
    source, target = Path(args.input), Path(args.output)
    if source.resolve() == target.resolve():
        raise ValueError("Keep original rendered manifests; output must differ")
    target.mkdir(parents=True, exist_ok=True)
    for path in source.glob("*.yaml"):
        documents = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
        (target / path.name).write_text(yaml.safe_dump_all(list(transform(documents, args.minio_gib)), sort_keys=False), encoding="utf-8")
    storage = {"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass", "metadata": {"name": "lake-standard"},
               "provisioner": "pd.csi.storage.gke.io", "parameters": {"type": "pd-standard"},
               "reclaimPolicy": "Delete", "allowVolumeExpansion": True, "volumeBindingMode": "WaitForFirstConsumer"}
    (target / "storageclass.yaml").write_text(yaml.safe_dump(storage, sort_keys=False), encoding="utf-8")
    print("GCP manifests generated locally; no cloud resources created.")


if __name__ == "__main__":
    main()
