"""Kafka (événements + CDC Debezium) -> Bronze Delta, en continu.

Les messages sont stockés tels quels (valeur JSON brute) avec topic, partition, offset,
horodatage Kafka, horodatage d'ingestion et source : aucune perte, rejouable.
"""
from common import config
from common.spark import get_spark, await_query
import os
from common.transforms import bronze_from_kafka

def start(spark):
    raw = (
        spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
    .option("subscribePattern", f"{config.EVENTS_TOPIC.replace('.', '[.]')}|{config.CDC_TOPIC_PATTERN}")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "200000")))
    .option("failOnDataLoss", "true")
    .load()
)

    query = (
        bronze_from_kafka(raw).writeStream.format(config.LAKE_FORMAT)
    .outputMode("append")
    .option("checkpointLocation", config.checkpoint("bronze_kafka_raw"))
    .partitionBy("topic", "ingest_date")
    .trigger(processingTime="10 seconds")
    .queryName("bronze_kafka_raw")
    .start(config.path("bronze", "kafka_raw"))
)
    return query


if __name__ == "__main__":
    await_query(start(get_spark("bronze-ingest")), "bronze")
