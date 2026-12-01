# One image for the Spark master/worker and every job (HDFS sink, speed layer, batch layer).
FROM apache/spark:4.3.0-python3

USER root
ARG MAVEN=https://repo1.maven.org/maven2
ADD ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/4.3.0/spark-sql-kafka-0-10_2.13-4.3.0.jar \
    ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.3.0/spark-token-provider-kafka-0-10_2.13-4.3.0.jar \
    ${MAVEN}/org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar \
    ${MAVEN}/org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar \
    /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar && pip install --no-cache-dir "numpy>=1.26"

WORKDIR /app
ENV PYTHONPATH=/app PATH="/opt/spark/bin:$PATH"
COPY deploy/spark/spark-defaults.conf deploy/spark/log4j2.properties /opt/spark/conf/
COPY streaming ./streaming
COPY batch ./batch
COPY serving ./serving
USER spark
