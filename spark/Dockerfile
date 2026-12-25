# Spark 4.0.1 image ships Python 3.10, which GX Core 1.x requires (>=3.10).
# (apache/spark:3.5.x images ship Python 3.8, too old for GX 1.x.)
FROM apache/spark:4.0.1-python3

USER root

# Kafka source/sink + Postgres JDBC driver baked into the image so the job
# does not need --packages (no Ivy download at startup).
ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.9.0/kafka-clients-3.9.0.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
    GX_ANALYTICS_ENABLED=false \
    PYSPARK_PYTHON=python3 \n    HOME=/opt/app

RUN mkdir -p /opt/app/checkpoints && chown -R spark:spark /opt/app
COPY --chown=spark:spark job/ /opt/app/job/
WORKDIR /opt/app/job
USER spark

CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", \
     "--conf", "spark.ui.showConsoleProgress=false", \
     "--py-files", "/opt/app/job/validation.py", "/opt/app/job/streaming_job.py"]
