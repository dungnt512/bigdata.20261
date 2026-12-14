"""Print one GKE manifest (JSON, accepted by `kubectl apply -f -`) for this repo's apps.

Mirrors the jobs that ran on the pilot cluster: the client-mode driver runs on the
core node, executors on the worker pool with one executor per VM
(infra/gcp-executor.yaml), credentials only via the lake-credentials secretRef.
Nothing is applied here; no cloud resource is touched.

  python -m infra.gke_jobs --image IMG ingest --run-id dense_001 --configmap lake-locked-dense
  python -m infra.gke_jobs --image IMG pipeline --run-id dense_001 --code-version src-x --workers 4 --cores 2
  python -m infra.gke_jobs --image IMG benchmark --name country-smj-w4 --workers 4 -- --schema run_dense_001 ...
  python -m infra.gke_jobs --image IMG graph --name collab-local-w4 --workers 4 -- --schema run_dense_001 ...
  python -m infra.gke_jobs --image IMG evidence
  python -m infra.gke_jobs --image IMG --code-configmap lake-code-src-x test --name src-x

--code-configmap mounts the repository code (infra.code_configmap) read-only at /app
of the driver/test pod, so new code runs on an existing runtime image.
"""
import argparse
import json
import re
from infra.code_configmap import items as code_items
from infra.launch import extra_conf as parse_extra, validate_driver_memory
from infra.source_version import digest

DNS_LABEL = re.compile(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?")
RUN_ID = re.compile(r"[a-z][a-z0-9_]{0,47}")
SIZE = re.compile(r"[1-9][0-9]*[mg]")
SECRET = [{"secretRef": {"name": "lake-credentials"}}]
DRIVER_RESOURCES = {"requests": {"cpu": "1", "memory": "2Gi"}, "limits": {"cpu": "2", "memory": "3Gi"}}
POD_ENV = [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
           {"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}]
EVIDENCE = {"name": "evidence", "persistentVolumeClaim": {"claimName": "lake-evidence"}}


def job(name, container, volumes=(), spark=False):
    if not DNS_LABEL.fullmatch(name):
        raise ValueError("Job name must be a DNS label of at most 63 characters: " + name)
    pod = {"restartPolicy": "Never", "nodeSelector": {"lake-role": "core"}, "containers": [container]}
    if volumes:
        pod["volumes"] = list(volumes)
    template = {"spec": pod}
    if spark:
        pod["serviceAccountName"] = "spark"
        template["metadata"] = {"labels": {"spark-role": "driver"}}
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": "lake"},
            "spec": {"backoffLimit": 0, "template": template}}


def spark_env(image, workers, cores=1, memory=None, overhead=None, request_cores=None, driver_memory=None,
              extra_conf=None):
    if not 1 <= workers <= 16 or not 1 <= cores <= 8:
        raise ValueError("workers must be 1..16 and cores 1..8")
    for value in (memory, overhead):
        if value and not SIZE.fullmatch(value):
            raise ValueError("Memory sizes look like 512m or 4g")
    if driver_memory is not None:
        validate_driver_memory(driver_memory)
    if request_cores and not re.fullmatch(r"[1-9][0-9]*m?", request_cores):
        raise ValueError("request cores look like 1500m or 2")
    env = [{"name": "LAKE_IMAGE", "value": image}, {"name": "AWS_REGION", "value": "us-east-1"},
           {"name": "SPARK_WORKERS", "value": str(workers)}, {"name": "SPARK_EXECUTOR_CORES", "value": str(cores)},
           {"name": "SPARK_EXECUTOR_NODE_ROLE", "value": "worker"},
           {"name": "SPARK_EXECUTOR_POD_TEMPLATE", "value": "/app/infra/gcp-executor.yaml"}]
    if extra_conf:
        parse_extra(extra_conf)  # fail at render time, not inside the cluster
    for key, value in (("SPARK_EXECUTOR_MEMORY", memory), ("SPARK_EXECUTOR_MEMORY_OVERHEAD", overhead),
                       ("SPARK_EXECUTOR_REQUEST_CORES", request_cores), ("SPARK_DRIVER_MEMORY", driver_memory),
                       ("SPARK_EXTRA_CONF", extra_conf)):
        if value:
            env.append({"name": key, "value": value})
    return env + POD_ENV


def ingest(image, run_id, configmap):
    script = ("python -m infra.bootstrap\n"
              "python -m ingest.run --manifest /input/locked.json --endpoint http://minio:9000"
              " --output /staging/manifest.json\n"
              "python -c \"import boto3; boto3.client('s3',endpoint_url='http://minio:9000')"
              f".upload_file('/staging/manifest.json','results','manifests/{run_id}.json')\"\n")
    container = {"name": "ingest", "image": image, "command": ["/bin/bash", "-ec"], "args": [script],
                 "envFrom": SECRET, "env": [{"name": "AWS_DEFAULT_REGION", "value": "us-east-1"}],
                 "resources": {"requests": {"cpu": "500m", "memory": "512Mi", "ephemeral-storage": "6Gi"},
                               "limits": {"cpu": "2", "memory": "1Gi", "ephemeral-storage": "12Gi"}},
                 "volumeMounts": [{"name": "manifest", "mountPath": "/input", "readOnly": True},
                                  {"name": "staging", "mountPath": "/staging"}]}
    volumes = [{"name": "manifest", "configMap": {"name": configmap}},
               {"name": "staging", "emptyDir": {"sizeLimit": "10Gi"}}]
    return job("lake-ingest-" + run_id.replace("_", "-"), container, volumes)


def pipeline(image, run_id, code_version, compact_mb, **sizing):
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+", code_version) or compact_mb < 0:
        raise ValueError("Invalid code version or compaction size")
    # The resolved manifest written by the ingest job is read from MinIO, not a ConfigMap.
    script = ("python -c \"import boto3; boto3.client('s3',endpoint_url='http://minio:9000')"
              f".download_file('results','manifests/{run_id}.json','/tmp/manifest.json')\"\n"
              f"exec python -m infra.launch pipeline --manifest /tmp/manifest.json --run-id {run_id}"
              f" --code-version {code_version} --compact-target-mb {compact_mb}\n")
    container = {"name": "driver", "image": image, "command": ["/bin/bash", "-ec"], "args": [script],
                 "envFrom": SECRET, "env": spark_env(image, **sizing), "resources": DRIVER_RESOURCES}
    return job("lake-pipeline-" + run_id.replace("_", "-"), container, spark=True)


def spark_app(app, image, name, arguments, **sizing):
    container = {"name": "driver", "image": image, "command": ["python", "-m", "infra.launch"],
                 "args": [app] + list(arguments), "envFrom": SECRET, "env": spark_env(image, **sizing),
                 "resources": DRIVER_RESOURCES, "volumeMounts": [{"name": "evidence", "mountPath": "/evidence"}]}
    return job(f"lake-{app}-{name}", container, [EVIDENCE], spark=True)


def test_job(image, name):
    """Full unit + Spark/Iceberg integration suite inside the runtime image (local Spark, no secrets)."""
    container = {"name": "tests", "image": image, "command": ["python", "-m", "unittest", "discover", "-s", "tests", "-v"],
                 "env": [{"name": "RUN_SPARK_TESTS", "value": "1"}, {"name": "SPARK_LOCAL_IP", "value": "127.0.0.1"},
                         {"name": "PYTHONWARNINGS", "value": "ignore::ResourceWarning"}],
                 "resources": {"requests": {"cpu": "1", "memory": "2Gi"}, "limits": {"cpu": "2", "memory": "3Gi"}}}
    return job("lake-test-" + name, container)


def with_code(manifest, configmap, root="."):
    """Mount the code ConfigMap at /app of the (single) container; refuse a stale ConfigMap."""
    expected = "lake-code-" + digest(root)
    if configmap != expected:
        raise ValueError(f"Code ConfigMap {configmap} does not match the working copy ({expected})")
    pod = manifest["spec"]["template"]["spec"] if manifest["kind"] == "Job" else manifest["spec"]
    pod.setdefault("volumes", []).append({"name": "code", "configMap": {"name": configmap, "items": code_items(root)}})
    pod["containers"][0].setdefault("volumeMounts", []).append({"name": "code", "mountPath": "/app", "readOnly": True})
    return manifest


def evidence_pod(image):
    """Idle pod on the core node that mounts the evidence PVC for kubectl cp / event-log export."""
    container = {"name": "reader", "image": image, "command": ["sleep", "7200"], "envFrom": SECRET,
                 "env": [{"name": "AWS_REGION", "value": "us-east-1"}],
                 "resources": {"requests": {"cpu": "100m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "1Gi"}},
                 "volumeMounts": [{"name": "evidence", "mountPath": "/evidence"}]}
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "lake-evidence-reader", "namespace": "lake"},
            "spec": {"restartPolicy": "Never", "nodeSelector": {"lake-role": "core"},
                     "containers": [container], "volumes": [EVIDENCE]}}


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", required=True)
    parser.add_argument("--code-configmap", help="Mount repository code from this ConfigMap at /app")
    sub = parser.add_subparsers(dest="kind", required=True)
    p = sub.add_parser("test")
    p.add_argument("--name", required=True)
    p = sub.add_parser("ingest")
    p.add_argument("--run-id", required=True)
    p.add_argument("--configmap", required=True)
    for kind in ("pipeline", "benchmark", "graph", "tuning"):
        p = sub.add_parser(kind)
        p.add_argument("--workers", type=int, required=True)
        p.add_argument("--cores", type=int, default=1)
        p.add_argument("--memory")
        p.add_argument("--overhead")
        p.add_argument("--request-cores")
        p.add_argument("--driver-memory")
        p.add_argument("--extra-conf", help="spark.key=value;spark.other=value, e.g. spark.locality.wait=0")
        if kind == "pipeline":
            p.add_argument("--run-id", required=True)
            p.add_argument("--code-version", required=True)
            p.add_argument("--compact-target-mb", type=int, default=128)
        else:
            p.add_argument("--name", required=True)
            p.add_argument("arguments", nargs=argparse.REMAINDER)
    sub.add_parser("evidence")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[a-z0-9.-]+(/[a-zA-Z0-9_.-]+)+:[a-zA-Z0-9_.-]+", args.image):
        raise ValueError("Image must be registry/path:tag")
    if getattr(args, "run_id", None) and not RUN_ID.fullmatch(args.run_id):
        raise ValueError("Invalid run id")
    if args.kind == "ingest":
        manifest = ingest(args.image, args.run_id, args.configmap)
    elif args.kind == "evidence":
        manifest = evidence_pod(args.image)
    elif args.kind == "test":
        manifest = test_job(args.image, args.name)
    else:
        sizing = dict(workers=args.workers, cores=args.cores, memory=args.memory, overhead=args.overhead,
                      request_cores=args.request_cores, driver_memory=args.driver_memory, extra_conf=args.extra_conf)
        if args.kind == "pipeline":
            manifest = pipeline(args.image, args.run_id, args.code_version, args.compact_target_mb, **sizing)
        else:
            extra = args.arguments[1:] if args.arguments[:1] == ["--"] else args.arguments
            manifest = spark_app(args.kind, args.image, args.name, extra, **sizing)
    if args.code_configmap:
        manifest = with_code(manifest, args.code_configmap)
    print(json.dumps(manifest, indent=2))
    return manifest


if __name__ == "__main__":
    main()
