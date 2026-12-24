FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /opt/jars && cd /opt/jars && M=https://repo1.maven.org/maven2 && \
  for a in io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar \
           io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar \
           org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.6/spark-sql-kafka-0-10_2.12-3.5.6.jar \
           org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.6/spark-token-provider-kafka-0-10_2.12-3.5.6.jar \
           org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
           org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
           org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
           com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
           org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; do curl -fsSLO "$M/$a" || exit 1; done
RUN python -m venv /opt/venv && mkdir -p /mlflow && chown airflow /mlflow
COPY docker/requirements.txt /tmp/requirements.txt
RUN /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
ENV PYTHONPATH=/opt/buscare TZ=UTC PYSPARK_PYTHON=/opt/venv/bin/python
USER airflow
