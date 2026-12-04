"""In-cluster Spark client driver; executor pods use the same built image."""
import argparse
import os
import subprocess
from infra.spark_config import main as render_config


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("app", choices=["pipeline", "benchmark"])
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    render_config()
    workers = int(os.environ.get("SPARK_WORKERS", "2"))
    if not 1 <= workers <= 16:
        raise ValueError("SPARK_WORKERS must be 1..16")
    props = {
        "spark.kubernetes.namespace": "lake",
        "spark.kubernetes.container.image": os.environ["LAKE_IMAGE"],
        "spark.driver.host": os.environ["POD_IP"],
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.kubernetes.driver.pod.name": os.environ["POD_NAME"],
        "spark.executor.instances": str(workers),
        "spark.executor.cores": "1",
        "spark.executor.memory": os.environ.get("SPARK_EXECUTOR_MEMORY", "2g"),
        "spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID": "lake-credentials:AWS_ACCESS_KEY_ID",
        "spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY": "lake-credentials:AWS_SECRET_ACCESS_KEY",
        "spark.executorEnv.AWS_REGION": "us-east-1",
        "spark.executorEnv.PYTHONPATH": "/app",
    }
    if os.environ.get("SPARK_EXECUTOR_MEMORY_OVERHEAD"):
        props["spark.executor.memoryOverhead"] = os.environ["SPARK_EXECUTOR_MEMORY_OVERHEAD"]
    if os.environ.get("SPARK_EXECUTOR_NODE_ROLE"):
        props["spark.kubernetes.executor.node.selector.lake-role"] = os.environ["SPARK_EXECUTOR_NODE_ROLE"]
    if os.environ.get("SPARK_EXECUTOR_POD_TEMPLATE"):
        props["spark.kubernetes.executor.podTemplateFile"] = os.environ["SPARK_EXECUTOR_POD_TEMPLATE"]
    command = ["/opt/spark/bin/spark-submit", "--properties-file", "/tmp/spark-defaults.conf",
               "--master", "k8s://https://kubernetes.default.svc", "--deploy-mode", "client"]
    for key, value in props.items():
        command += ["--conf", key+"="+value]
    command += ["/app/pipeline.py" if args.app == "pipeline" else "/app/experiments/benchmark.py"]
    command += args.arguments[1:] if args.arguments[:1] == ["--"] else args.arguments
    subprocess.run(command, check=True)


if __name__ == "__main__":
    main()
