"""In-cluster Spark client driver; executor pods use the same built image."""
import argparse
import os
import re
import subprocess
from infra.spark_config import main as render_config


MAX_DRIVER_HEAP_MIB = 2048  # Leave 1 GiB of the 3 GiB driver Pod limit for non-heap memory.


def validate_driver_memory(value):
    if not re.fullmatch(r"[1-9][0-9]*[mg]", value):
        raise ValueError("Driver memory must look like 512m or 2g")
    if int(value[:-1]) * (1024 if value.endswith("g") else 1) > MAX_DRIVER_HEAP_MIB:
        raise ValueError("Driver heap must be at most 2 GiB for the 3 GiB driver Pod")


def extra_conf(text):
    """'spark.a=1;spark.b=x' -> dict; experiment knobs such as spark.locality.wait=0."""
    props = {}
    for item in filter(None, (part.strip() for part in text.split(";"))):
        key, _, value = item.partition("=")
        if not re.fullmatch(r"spark\.[A-Za-z0-9.]+", key) or not re.fullmatch(r"[A-Za-z0-9._:-]+", value):
            raise ValueError("SPARK_EXTRA_CONF items look like spark.key=value; got " + item)
        if "secret" in key.lower() or "password" in key.lower():
            raise ValueError("Credentials are never passed through SPARK_EXTRA_CONF")
        if key == "spark.driver.memory":
            validate_driver_memory(value)
        props[key] = value
    return props


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("app", choices=["pipeline", "benchmark", "graph", "tuning"])
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    render_config()
    workers = int(os.environ.get("SPARK_WORKERS", "2"))
    if not 1 <= workers <= 16:
        raise ValueError("SPARK_WORKERS must be 1..16")
    # Benchmarks keep 1 core/executor for comparability; ETL may run 2 tasks per worker VM.
    cores = int(os.environ.get("SPARK_EXECUTOR_CORES", "1"))
    if not 1 <= cores <= 8:
        raise ValueError("SPARK_EXECUTOR_CORES must be 1..8")
    props = {
        "spark.kubernetes.namespace": "lake",
        "spark.kubernetes.container.image": os.environ["LAKE_IMAGE"],
        "spark.driver.host": os.environ["POD_IP"],
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.kubernetes.driver.pod.name": os.environ["POD_NAME"],
        "spark.executor.instances": str(workers),
        "spark.executor.cores": str(cores),
        "spark.executor.memory": os.environ.get("SPARK_EXECUTOR_MEMORY", "2g"),
        "spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID": "lake-credentials:AWS_ACCESS_KEY_ID",
        "spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY": "lake-credentials:AWS_SECRET_ACCESS_KEY",
        "spark.executorEnv.AWS_REGION": "us-east-1",
        "spark.executorEnv.PYTHONPATH": "/app",
    }
    if os.environ.get("SPARK_EXECUTOR_MEMORY_OVERHEAD"):
        props["spark.executor.memoryOverhead"] = os.environ["SPARK_EXECUTOR_MEMORY_OVERHEAD"]
    if os.environ.get("SPARK_DRIVER_MEMORY"):
        # Client mode: read by spark-submit before the driver JVM starts.
        validate_driver_memory(os.environ["SPARK_DRIVER_MEMORY"])
        props["spark.driver.memory"] = os.environ["SPARK_DRIVER_MEMORY"]
    if os.environ.get("SPARK_EXECUTOR_REQUEST_CORES"):
        # Pod CPU request below the task-slot count, e.g. 1500m so 2 slots fit an e2-standard-2.
        props["spark.kubernetes.executor.request.cores"] = os.environ["SPARK_EXECUTOR_REQUEST_CORES"]
    props.update(extra_conf(os.environ.get("SPARK_EXTRA_CONF", "")))
    if os.environ.get("SPARK_EXECUTOR_NODE_ROLE"):
        props["spark.kubernetes.executor.node.selector.lake-role"] = os.environ["SPARK_EXECUTOR_NODE_ROLE"]
    if os.environ.get("SPARK_EXECUTOR_POD_TEMPLATE"):
        props["spark.kubernetes.executor.podTemplateFile"] = os.environ["SPARK_EXECUTOR_POD_TEMPLATE"]
    command = ["/opt/spark/bin/spark-submit", "--properties-file", "/tmp/spark-defaults.conf",
               "--master", "k8s://https://kubernetes.default.svc", "--deploy-mode", "client"]
    for key, value in props.items():
        command += ["--conf", key+"="+value]
    command += [{"pipeline": "/app/pipeline.py", "benchmark": "/app/experiments/benchmark.py",
                 "graph": "/app/analytics/graph.py", "tuning": "/app/experiments/tuning.py"}[args.app]]
    command += args.arguments[1:] if args.arguments[:1] == ["--"] else args.arguments
    subprocess.run(command, check=True)


if __name__ == "__main__":
    main()
