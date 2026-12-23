FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN apt-get update && apt-get install -y --no-install-recommends curl python3-pip && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir pytest==8.3.3 || pip3 install --no-cache-dir --break-system-packages pytest==8.3.3

# Connecteurs ajoutes au classpath de Spark : Delta Lake, Kafka, acces S3 (S3A).
# Les versions sont figees et compatibles entre elles (Spark 3.5.3 / Delta 3.2.0 / Hadoop 3.3.4).
ARG MVN=https://repo1.maven.org/maven2
RUN set -eux; cd /opt/spark/jars; \
    for u in \
      io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
      io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
      io/delta/delta-storage-s3-dynamodb/3.2.0/delta-storage-s3-dynamodb-3.2.0.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ; \
    do curl -fsSLO "$MVN/$u"; done

USER spark
