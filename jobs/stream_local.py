"""Les trois couches Delta dans une JVM Spark locale, pour une démo sur 8 Go.

La configuration complète garde les workers distribués. Ce mode réutilise les
mêmes traitements et checkpoints, et attend la création des tables amont.
"""
import time

from common import config
from common.pg import record_runtime
from common.spark import exists, get_spark, read_stream, watch
from bronze_ingest import start
from silver_stream import process as silver
from gold_stream import process as gold

spark = get_spark("elan-medallion-local")
queries = {"bronze": start(spark)}
started_at = {"bronze": time.time()}
last_heartbeat = 0.0
try:
    while True:
        for name, layer, table, handler, checkpoint in [
            ("silver", "bronze", "kafka_raw", silver, "silver_from_bronze"),
            ("gold", "silver", "events", gold, "gold_kpi_minute"),
        ]:
            if name not in queries and exists(spark, layer, table):
                queries[name] = (read_stream(spark, layer, table).writeStream
                                 .foreachBatch(handler)
                                 .option("checkpointLocation", config.checkpoint(checkpoint))
                                 .trigger(processingTime="30 seconds")
                                 .queryName(name).start())
                started_at[name] = time.time()
        for name, query in queries.items():
            if not query.isActive:
                error = query.exception()
                raise RuntimeError(f"Le flux {name} s'est arrêté : {error}")
        if time.time() - last_heartbeat >= 30:
            for name, query in queries.items():
                watch(query, name, started_at[name])
            last_heartbeat = time.time()
        time.sleep(5)
finally:
    for name, query in queries.items():
        query.stop()
        record_runtime(name, False)
    spark.stop()
