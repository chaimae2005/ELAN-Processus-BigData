#!/bin/sh
# Télécharge les connecteurs Spark (Delta Lake, Kafka, PostgreSQL) au moment du build de l'image.
set -e
DEST=${1:-/opt/spark/jars}
M=https://repo1.maven.org/maven2
for j in \
  io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
  io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
  org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
  org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
  org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
  org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
  org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; do
  curl -fsSL -o "$DEST/$(basename $j)" "$M/$j"
done
