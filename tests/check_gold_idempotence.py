"""Vérifie une reprise Gold sur le lakehouse courant, sans vider les données.

À exécuter avec le générateur et le streaming en pause, dans l'image Spark.
"""
from common.pg import connect
from common.spark import get_spark, read
from gold_stream import process

spark = get_spark("check-gold-idempotence")
events = read(spark, "silver", "events").cache()
assert events.take(1), "Silver vide"


def totals():
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*),sum(vues),sum(paniers),sum(payees),sum(ca) FROM serving.kpi_minute")
        return cur.fetchone()


process(events, 1000000000)
first = totals()
process(events, 1000000000)
assert totals() == first, "Une reprise a doublé ou modifié les indicateurs"
print("PASS : rejouer le même lot Gold conserve exactement les totaux", first)
spark.stop()
