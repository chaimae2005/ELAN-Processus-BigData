"""Rétention et maintenance du lakehouse (exécuté chaque nuit par Airflow).

- Bronze : messages > 180 jours supprimés ; messages CDC « users » > 30 jours masqués
  (la valeur brute contient nom et e-mail, inutiles une fois Silver construite) ;
- Quarantaine > 30 jours supprimée ; scores d'abandon > 90 jours supprimés ;
- Delta : OPTIMIZE + Z-ORDER sur silver.events, puis VACUUM (168 h).
Les durées sont celles déclarées dans governance/catalog.yaml.
"""
from pyspark.sql import functions as F
import os
import time

from common import config
from common.spark import exists, get_spark, read, write

spark = get_spark("rgpd-retention")
DELTA = config.LAKE_FORMAT == "delta"


def apply(layer, table, condition, updates=None):
    if not exists(spark, layer, table):
        return 0
    n = read(spark, layer, table).filter(condition).count()
    if n and DELTA:
        from delta.tables import DeltaTable

        t = DeltaTable.forPath(spark, config.path(layer, table))
        t.update(condition, updates) if updates else t.delete(condition)
    elif n:
        df = read(spark, layer, table)
        if updates:
            for c, e in updates.items():
                df = df.withColumn(c, F.when(condition, e).otherwise(F.col(c)))
        else:
            df = df.filter(~F.coalesce(condition, F.lit(False)))
        parts = [c for c in ("topic", "ingest_date", "date_session") if c in df.columns]
        write(df.localCheckpoint(), layer, table, partition_by=parts or None)
    print(f"{layer}.{table} : {n:,} ligne(s) {'masquées' if updates else 'supprimées'}")
    return n


apply("bronze", "kafka_raw", F.col("ingest_date") < F.date_sub(F.current_date(), 180))
apply("bronze", "kafka_raw",
      F.col("topic").isin("pg.app.users", "commerce.public.users") & (F.col("ingest_date") < F.date_sub(F.current_date(), 30))
      & ~F.col("value").startswith('{"masque"'),
      {"value": F.lit('{"masque": true}')})
apply("silver", "quarantine_events", F.col("ingestion_ts") < F.current_timestamp() - F.expr("INTERVAL 30 DAYS"))
apply("gold", "abandon_risk", F.col("date_session") < F.date_sub(F.current_date(), 90))
apply("silver", "payments", F.col("created_at") < F.current_timestamp() - F.expr("INTERVAL 180 DAYS"))
apply("gold", "kpi_commerce_minute", F.col("window_start") < F.current_timestamp() - F.expr("INTERVAL 180 DAYS"))

if DELTA:
    from delta.tables import DeltaTable

    DeltaTable.forPath(spark, config.path("silver", "events")).optimize().executeZOrderBy("session_id")
    for name in ("bronze/kafka_raw", "silver/events", "silver/quarantine_events", "silver/orders",
                 "silver/customers", "gold/abandon_risk"):
        layer, table = name.split("/")
        table_path = config.path(layer, table)
        old_files = "://" in table_path or any(
            file.endswith(".parquet") and os.path.getmtime(os.path.join(folder,file)) < time.time()-168*3600
            for folder, _, files in os.walk(table_path) for file in files)
        if old_files and exists(spark, layer, table):
            DeltaTable.forPath(spark, config.path(layer, table)).vacuum(168)
    print("OPTIMIZE / Z-ORDER / VACUUM effectués")
