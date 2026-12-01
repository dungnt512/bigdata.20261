FROM python:3.11.15-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates bash tini \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYSPARK_PYTHON=/usr/local/bin/python \
    PYTHONPATH=/app \
    ICEBERG_JAR=/opt/jars/iceberg.jar \
    SPARK_HOME=/opt/spark
RUN pip install --no-cache-dir pyspark==3.5.7 boto3==1.35.99 pyyaml==6.0.2
RUN mkdir -p /opt/jars && python -c "import urllib.request; urllib.request.urlretrieve('https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar', '/opt/jars/iceberg.jar')"
RUN ln -s /usr/local/lib/python3.11/site-packages/pyspark /opt/spark \
    && cp /opt/jars/iceberg.jar /opt/spark/jars/ \
    && python -c "import urllib.request; base='https://repo.maven.apache.org/maven2/'; items={'org/apache/iceberg/iceberg-aws-bundle/1.8.1/iceberg-aws-bundle-1.8.1.jar':'iceberg-aws.jar','org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar':'postgresql.jar','org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar':'hadoop-aws.jar','com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar':'aws-sdk.jar'}; [urllib.request.urlretrieve(base+url,'/opt/spark/jars/'+name) for url,name in items.items()]" \
    && python -c "import urllib.request; urllib.request.urlretrieve('https://raw.githubusercontent.com/apache/spark/v3.5.7/resource-managers/kubernetes/docker/src/main/dockerfiles/spark/entrypoint.sh','/opt/entrypoint.sh')" \
    && chmod +x /opt/entrypoint.sh
WORKDIR /app
COPY . /app
ENTRYPOINT ["/opt/entrypoint.sh"]
CMD ["python", "-m", "unittest", "discover", "-s", "tests", "-v"]
