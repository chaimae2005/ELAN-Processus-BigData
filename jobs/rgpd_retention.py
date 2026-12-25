"""Rétention et maintenance du lakehouse (exécuté chaque nuit par Airflow).

- Bronze : messages > 180 jours supprimés ; messages CDC « users » > 30 jours masqués
  (la valeur brute contient nom et e-mail, inutiles une fois Silver construite) ;
- Quarantaine > 30 jours supprimée ; scores d'abandon > 90 jours supprimés ;
- Événements et features de session > 24 mois supprimés ; clients sans commande depuis 3 ans supprimés ;
- Commandes, lignes et paiements > 10 ans supprimés (obligation comptable) ;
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
apply("silver", "events", F.col("event_date") < F.add_months(F.current_date(), -24))
apply("gold", "session_features", F.col("date_session") < F.add_months(F.current_date(), -24))
ten_years = F.add_months(F.current_date(), -120)
if exists(spark, "silver", "orders"):
    orders = read(spark, "silver", "orders")
    old_orders = [r[0] for r in orders.filter(F.col("created_at") < ten_years).select("id").collect()]
    # Les deux listes sont calculées avant toute suppression, sur le même état des commandes.
    inactive = []
    if exists(spark, "silver", "customers"):
        # Dernière activité = dernière commande, ou inscription si le client n'a jamais commandé.
        last = orders.groupBy("user_key").agg(F.max("created_at").alias("derniere"))
        inactive = [r[0] for r in read(spark, "silver", "customers").join(last, "user_key", "left")
                    .filter(F.coalesce("derniere", "signup_ts") < F.add_months(F.current_date(), -36))
                    .select("user_key").collect()]
    if old_orders:
        apply("silver", "order_lines", F.col("order_id").isin(old_orders))
        apply("silver", "orders", F.col("id").isin(old_orders))
    if inactive:
        apply("silver", "customers", F.col("user_key").isin(inactive))
        apply("gold", "customer_profiles", F.col("user_key").isin(inactive))
apply("silver", "payments", F.col("created_at") < ten_years)
apply("gold", "kpi_commerce_minute", F.col("window_start") < F.current_timestamp() - F.expr("INTERVAL 180 DAYS"))

if DELTA:
    from delta.tables import DeltaTable

    if spark.sparkContext.master.startswith("local"):
        # Par défaut Delta compacte dix partitions en parallèle, trop pour la mémoire du mode Demo.
        spark.conf.set("spark.databricks.delta.optimize.maxThreads", "2")
    DeltaTable.forPath(spark, config.path("silver", "events")).optimize().executeZOrderBy("session_id")
    for name in ("bronze/kafka_raw", "silver/events", "silver/quarantine_events", "silver/orders",
                 "silver/customers", "silver/order_lines", "silver/payments", "gold/abandon_risk",
                 "gold/customer_profiles", "gold/session_features"):
        layer, table = name.split("/")
        table_path = config.path(layer, table)
        old_files = "://" in table_path or any(
            file.endswith(".parquet") and os.path.getmtime(os.path.join(folder,file)) < time.time()-168*3600
            for folder, _, files in os.walk(table_path) for file in files)
        if old_files and exists(spark, layer, table):
            DeltaTable.forPath(spark, config.path(layer, table)).vacuum(168)
    print("OPTIMIZE / Z-ORDER / VACUUM effectués")
