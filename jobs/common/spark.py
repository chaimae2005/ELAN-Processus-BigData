"""Création de la SparkSession et accès homogène aux tables du lakehouse."""
from __future__ import annotations

import datetime as dt
import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession

from common import config

log = logging.getLogger("spark")


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "8"))
        .config("spark.databricks.delta.snapshotPartitions", os.environ.get("SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
    )
    if config.LAKE_FORMAT == "delta":
        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def exists(spark: SparkSession, layer: str, table: str) -> bool:
    p = config.path(layer, table)
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(p)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(hpath):
        return False
    if config.LAKE_FORMAT == "delta":
        # Le répertoire _delta_log peut apparaître avant la première transaction.
        # Attendre un snapshot valide évite DELTA_SCHEMA_NOT_SET au démarrage.
        from delta.tables import DeltaTable
        return DeltaTable.isDeltaTable(spark, p)
    return True


def read(spark: SparkSession, layer: str, table: str) -> DataFrame:
    return spark.read.format(config.LAKE_FORMAT).load(config.path(layer, table))


def read_stream(spark: SparkSession, layer: str, table: str) -> DataFrame:
    reader = spark.readStream.format(config.LAKE_FORMAT)
    if config.LAKE_FORMAT == "delta":
        reader = reader.option("skipChangeCommits", "true")
    return reader.load(config.path(layer, table))


def write(df: DataFrame, layer: str, table: str, mode: str = "overwrite", partition_by: list[str] | None = None) -> None:
    w = df.write.format(config.LAKE_FORMAT).mode(mode)
    if config.LAKE_FORMAT == "delta" and mode == "overwrite":
        w = w.option("overwriteSchema", "true")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.save(config.path(layer, table))


def insert_new(spark: SparkSession, df: DataFrame, layer: str, table: str, keys: list[str],
               partition_by: list[str] | None = None, date_col: str | None = None) -> None:
    """Insertion idempotente : n'ajoute que les clés absentes (déduplication inter-lots).

    Delta : MERGE ... WHEN NOT MATCHED THEN INSERT. Parquet (tests) : anti-jointure puis append.
    date_col limite la recherche des doublons aux dates du lot, à un jour près : la table entière
    n'est plus relue à chaque micro-lot.
    """
    df = df.dropDuplicates(keys)
    if not exists(spark, layer, table):
        write(df, layer, table, mode="overwrite", partition_by=partition_by)
        return
    if config.LAKE_FORMAT == "delta":
        from delta.tables import DeltaTable

        target = DeltaTable.forPath(spark, config.path(layer, table))
        cond = " AND ".join(f"t.{k} = s.{k}" for k in keys) + bounds(df, date_col, margin_days=1)
        target.alias("t").merge(df.alias("s"), cond).whenNotMatchedInsertAll().execute()
    else:
        existing = read(spark, layer, table).select(*keys)
        w = df.join(existing, keys, "left_anti").write.format("parquet").mode("append")
        if partition_by:
            w = w.partitionBy(*partition_by)
        w.save(config.path(layer, table))


def bounds(df: DataFrame, col: str | None, margin_days: int = 0) -> str:
    """Condition sur la table cible qui permet à Delta d'ignorer les fichiers hors de la période du lot."""
    if not col:
        return ""
    from pyspark.sql import functions as F

    kind = dict(df.dtypes)[col]
    low, high = df.agg(F.min(col).cast("string"), F.max(col).cast("string")).first()
    if low is None:
        return ""
    return (f" AND t.{col} >= CAST('{low}' AS {kind}) - INTERVAL {margin_days} DAYS"
            f" AND t.{col} <= CAST('{high}' AS {kind}) + INTERVAL {margin_days} DAYS")


def upsert(spark: SparkSession, df: DataFrame, layer: str, table: str, keys: list[str], order_col: str,
           compare_order: bool = True, range_col: str | None = None) -> None:
    """Upsert « dernière version gagne » (tables issues du CDC)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    if not exists(spark, layer, table):
        write(df, layer, table)
        return
    if config.LAKE_FORMAT == "delta":
        from delta.tables import DeltaTable

        target = DeltaTable.forPath(spark, config.path(layer, table))
        cond = " AND ".join(f"t.{k} = s.{k}" for k in keys) + bounds(df, range_col)
        merge = target.alias("t").merge(df.alias("s"), cond)
        if compare_order:
            merge = merge.whenMatchedUpdateAll(condition=f"s.{order_col} >= t.{order_col}")
        else:
            merge = merge.whenMatchedUpdateAll()
        merge.whenNotMatchedInsertAll().execute()
    else:
        old = read(spark, layer, table)
        merged = old.join(df.select(*keys), keys, "left_anti").unionByName(df, allowMissingColumns=True)
        merged = merged.localCheckpoint()
        write(merged, layer, table)


def write_serving(df: DataFrame, table: str, mode: str = "overwrite") -> None:
    """Publie une table Gold dans la couche de service PostgreSQL (lue par Superset, Grafana, l'app)."""
    (df.write.format("jdbc").option("url", config.JDBC_URL).option("dbtable", f"serving.{table}")
     .option("truncate", "true").options(**config.JDBC_PROPS).mode(mode).save())


def progress_age(query, started_at: float, now: float | None = None) -> float:
    """Secondes écoulées depuis la dernière progression du flux.

    Même sans nouvelle donnée, Spark publie une progression toutes les dix secondes environ : une
    progression ancienne signifie donc qu'un lot est bloqué, et non que la boutique est calme.
    """
    now = time.time() if now is None else now
    stamp = (query.lastProgress or {}).get("timestamp")
    last = dt.datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp() if stamp else started_at
    return max(0.0, now - max(last, started_at))


def watch(query, name: str, started_at: float) -> None:
    """Publie l'état réel d'un flux. Au-delà de STREAM_RESTART_AFTER_S sans progression, arrête le
    processus : Docker le relance et le flux reprend au dernier point de contrôle, sans perte."""
    from common.pg import record_runtime

    age = progress_age(query, started_at)
    record_runtime(name, query.isActive and age < config.STREAM_STALLED_AFTER_S,
                   (query.lastProgress or {}).get("batchId", -1))
    if age >= config.STREAM_RESTART_AFTER_S:
        log.error("Flux %s bloqué depuis %.0f s : redémarrage depuis le point de contrôle", name, age)
        os._exit(1)


def await_query(query, name: str) -> None:
    """Attend la fin du flux en publiant un état indépendant de la présence de nouveaux événements."""
    from common.pg import record_runtime
    started_at = time.time()
    try:
        while query.isActive:
            watch(query, name, started_at)
            query.awaitTermination(30)
        if query.exception():
            raise RuntimeError(str(query.exception()))
    finally:
        record_runtime(name, False)
