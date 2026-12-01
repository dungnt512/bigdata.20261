"""Render Spark config in the container, never commit generated secret config."""
import os
from pathlib import Path


def main():
    props = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog",
        "spark.sql.catalog.lake.uri": os.environ.get("CATALOG_URI", "jdbc:postgresql://postgres:5432/iceberg_catalog"),
        "spark.sql.catalog.lake.jdbc.user": os.environ["PGUSER"],
        "spark.sql.catalog.lake.jdbc.password": os.environ["PGPASSWORD"],
        "spark.sql.catalog.lake.jdbc.schema-version": "V1",
        "spark.sql.catalog.lake.warehouse": "s3://lake/warehouse",
        "spark.sql.catalog.lake.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.lake.s3.endpoint": os.environ.get("S3_ENDPOINT", "http://minio:9000"),
        "spark.sql.catalog.lake.s3.path-style-access": "true",
        "spark.hadoop.fs.s3a.endpoint": os.environ.get("S3_ENDPOINT", "http://minio:9000"),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        "spark.sql.session.timeZone": "UTC",
        "spark.dynamicAllocation.enabled": "false",
        "spark.eventLog.enabled": "true",
        "spark.eventLog.compress": "false",
        "spark.eventLog.rolling.enabled": "false",
        "spark.eventLog.dir": os.environ.get("SPARK_EVENTLOG_DIR", "s3a://results/spark-events"),
        "spark.redaction.regex": "(?i)secret|password|token|access[.]?key",
    }
    if any("\n" in v or "\r" in v for v in props.values()):
        raise ValueError("Config values cannot contain newlines")
    path = Path(os.environ.get("SPARK_CONFIG_OUTPUT", "/tmp/spark-defaults.conf"))
    path.write_text("\n".join(f"{k} {v}" for k, v in props.items())+"\n", encoding="utf-8")
    path.chmod(0o600)


if __name__ == "__main__":
    main()
