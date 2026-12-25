"""Bronze -> Silver, en continu (foreachBatch).

Pour chaque micro-lot :
  1. événements : parsing typé, contrôles Great Expectations, quarantaine des lignes invalides,
     déduplication exacte sur event_id (MERGE), pseudonymisation de l'identifiant client ;
  2. CDC Debezium : upsert des commandes, lignes, produits et clients (pseudonymisés).
"""
import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import config, pg, quality
from common.spark import await_query, get_spark, insert_new, read_stream, upsert, write
from common.transforms import (parse_cdc, parse_events, quality_flags, silver_customers,
                               to_silver_events)

log = logging.getLogger("silver")
spark = get_spark("silver-stream")


def process_events(bronze: DataFrame, batch_id: int) -> None:
    events = parse_events(bronze)
    flagged = quality_flags(events).persist()
    total = flagged.count()
    if total == 0:
        flagged.unpersist()
        return
    # Rapport Great Expectations sur le lot entrant (entrée de la couche Silver)
    try:
        pg.insert_quality(quality.validate(flagged.drop("_errors", "_valid", "_raw")))
    except Exception as exc:  # le rapport ne doit pas bloquer le flux
        log.warning("GE indisponible pour le lot %s : %s", batch_id, exc)

    invalid = flagged.filter(~F.col("_valid"))
    n_invalid = invalid.count()
    if n_invalid:
        write(invalid.select("_raw", "_errors", "kafka_ts", "ingestion_ts", "_partition", "_offset",
                             F.lit(batch_id).alias("batch_id")),
              "silver", "quarantine_events", mode="append")
    valid = to_silver_events(flagged.filter("_valid"))
    erased = pg.erased_keys()
    if erased:
        valid = valid.withColumn("user_key", F.when(F.col("user_key").isin(erased),
                                      F.lit(None).cast("string")).otherwise(F.col("user_key")))
    insert_new(spark, valid, "silver", "events", keys=["event_id"], partition_by=["event_date"],
               date_col="event_date")
    max_ts = flagged.agg(F.max("event_time")).first()[0]
    pg.record_health("silver_events", batch_id, total, total - n_invalid, n_invalid, max_ts)
    flagged.unpersist()


def process_cdc(bronze: DataFrame) -> None:
    from common.commerce_cdc import parse_commerce
    payments = parse_commerce(bronze, "payments")
    if payments.take(1):
        upsert(spark, payments, "silver", "payments", keys=["id"], order_col="_cdc_seq")
    orders = parse_cdc(bronze, "orders")
    if orders.take(1):
        orders = (orders.withColumn("created_at", F.to_timestamp("created_at"))
                            .withColumn("updated_at", F.to_timestamp("updated_at"))
                            .withColumn("user_key", F.sha2(F.concat(F.lit(config.PSEUDO_SECRET), F.lit("|"),
                                                                    F.col("user_id").cast("string")), 256))
                            .drop("user_id"))
        erased = pg.erased_keys()
        if erased:
            orders = orders.withColumn("user_key", F.when(F.col("user_key").isin(erased),
                                            F.lit(None).cast("string")).otherwise(F.col("user_key")))
        upsert(spark, orders,
               "silver", "orders", keys=["id"], order_col="_cdc_seq")
    lines = parse_cdc(bronze, "order_lines")
    if lines.take(1):
        upsert(spark, lines, "silver", "order_lines", keys=["order_id", "product_id"], order_col="_cdc_seq")
    products = parse_cdc(bronze, "products")
    if products.take(1):
        upsert(spark, products.withColumn("updated_at", F.to_timestamp("updated_at")),
               "silver", "products", keys=["id"], order_col="_cdc_seq")
    users = parse_cdc(bronze, "users")
    if users.take(1):
        customers = silver_customers(users)
        erased = pg.erased_keys()
        if erased:
            customers = customers.filter(~F.col("user_key").isin(erased))
        upsert(spark, customers, "silver", "customers", keys=["user_key"], order_col="_cdc_seq")


def process(bronze: DataFrame, batch_id: int) -> None:
    bronze = bronze.persist()
    process_events(bronze, batch_id)
    process_cdc(bronze)
    bronze.unpersist()


if __name__ == "__main__":
    stream = read_stream(spark, "bronze", "kafka_raw")
    query = (stream.writeStream.foreachBatch(process)
     .option("checkpointLocation", config.checkpoint("silver_from_bronze"))
     .trigger(processingTime="15 seconds")
     .queryName("silver_from_bronze")
     .start())
    await_query(query, "silver")
