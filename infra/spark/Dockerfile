# DataPulse – image Spark : image officielle Apache Spark + connecteurs du projet.
#   - Iceberg (tables du lakehouse)
#   - PostgreSQL JDBC (catalogue Iceberg stocké dans PostgreSQL)
#   - Kafka (Spark Structured Streaming)
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

ARG ICEBERG_VERSION=1.6.1
ARG SPARK_VERSION=3.5.3
ARG MAVEN=https://repo1.maven.org/maven2

USER root

ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

COPY spark-defaults.conf /opt/datapulse/spark-defaults.conf
COPY entrypoint.sh /opt/datapulse/entrypoint.sh
RUN chmod 755 /opt/datapulse/entrypoint.sh \
 && mkdir -p /opt/spark/conf /opt/spark/work \
 && chown -R spark:spark /opt/spark/conf /opt/spark/work

USER spark
ENV PYSPARK_PYTHON=python3
ENTRYPOINT ["/opt/datapulse/entrypoint.sh"]
