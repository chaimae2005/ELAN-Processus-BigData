"""Silver -> Gold temps réel : KPI par minute et par catégorie + moteur d'alertes.

Chaque lot recalcule ses minutes depuis Silver et remplace les agrégats dans Gold
Delta puis PostgreSQL. Une reprise du lot ne double pas les ventes.
"""
import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import alerts, config, pg
from common.spark import await_query, get_spark, read, read_stream, upsert
from common.transforms import business_events, compute_kpis

log = logging.getLogger("gold")
spark = get_spark("gold-stream")


def process(events: DataFrame, batch_id: int) -> None:
    windows = events.select(F.date_trunc("minute", "event_time").alias("window_start")).distinct()
    if not windows.take(1):
        return
    first_day, last_day = windows.agg(F.to_date(F.min("window_start")), F.to_date(F.max("window_start"))).first()
    source = (business_events(read(spark, "silver", "events"))
              .filter(F.col("event_date").between(first_day, last_day))  # seules les partitions utiles sont lues
              .withColumn("window_start", F.date_trunc("minute", "event_time"))
              .join(windows, "window_start", "left_semi").drop("window_start"))
    kpis = compute_kpis(source, "minute", config.LOGIC_VERSION).persist()
    try:
        upsert(spark, kpis.withColumn("_batch_id", F.lit(batch_id)), "gold", "kpi_minute",
               keys=["window_start", "category"], order_col="_batch_id", compare_order=False, range_col="window_start")
        pg.upsert_kpi_minute([r.asDict() for r in kpis.collect()])
        commerce_events = source.filter(F.col("producer").startswith("commerce-"))
        commerce_kpis = compute_kpis(commerce_events, "minute", config.LOGIC_VERSION)
        commerce_rows = [r.asDict() for r in commerce_kpis.collect()]
        if commerce_rows:
            upsert(spark, commerce_kpis.withColumn("_batch_id", F.lit(batch_id)), "gold", "kpi_commerce_minute",
                   keys=["window_start", "category"], order_col="_batch_id", compare_order=False, range_col="window_start")
            pg.publish_commerce_kpis(commerce_rows, commerce_events.agg(F.max("event_time")).first()[0])
            from common.commerce_alerts import evaluate as commerce_alerts
            log.warning("Évaluation des alertes ELAN : %s", commerce_alerts())
        opened = alerts.evaluate()
        if opened:
            log.warning("Alertes ouvertes : %s", opened)
    finally:
        kpis.unpersist()


if __name__ == "__main__":
    stream = read_stream(spark, "silver", "events")
    query = (stream.writeStream.foreachBatch(process)
     .option("checkpointLocation", config.checkpoint("gold_kpi_minute"))
     .trigger(processingTime="15 seconds")
     .queryName("gold_kpi_minute")
     .start())
    await_query(query, "gold")
