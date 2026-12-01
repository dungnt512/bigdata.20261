"""Create missing buckets and event-log prefix; never delete stored data."""
import os
import boto3
from botocore.exceptions import ClientError


def main():
    client = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://minio:9000"))
    for bucket in ("raw", "lake", "results"):
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError as exc:
            if str(exc.response["Error"]["Code"]) not in ("404", "NoSuchBucket", "NotFound"):
                raise
            client.create_bucket(Bucket=bucket)
    client.put_object(Bucket="results", Key="spark-events/", Body=b"")


if __name__ == "__main__":
    main()
