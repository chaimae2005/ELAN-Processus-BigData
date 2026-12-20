"""Démonstration Kappa : retraitement (rejeu) depuis le journal Kafka après un changement de logique.

  1. relit ecom.events depuis l'offset le plus ancien (batch Kafka, rétention 90 jours) ;
  2. applique la MÊME chaîne de code que le streaming (parse -> qualité -> Silver -> KPI)
     avec la nouvelle version de logique (--logic-version) ;
  3. écrit le résultat dans gold/kpi_minute_v<N> et serving.kpi_minute_v<N> ;
  4. compare l'ancienne et la nouvelle version, puis (option --swap) bascule la table de service.

Exemple : spark-submit replay.py --logic-version 2 --swap
"""
import argparse

from pyspark.sql import functions as F

from common import config
from common import pg
from common.pg import connect
from common.spark import get_spark, write, write_serving
from common.transforms import business_events, bronze_from_kafka, compute_kpis, parse_events, quality_flags, to_silver_events

parser = argparse.ArgumentParser()
parser.add_argument("--logic-version", type=int, default=2)
parser.add_argument("--swap", action="store_true", help="remplace serving.kpi_minute par la nouvelle version")
args = parser.parse_args()

spark = get_spark(f"kappa-replay-v{args.logic_version}")

log_df = (spark.read.format("kafka").option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
          .option("subscribe", config.EVENTS_TOPIC)
          .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
print(f"Messages relus depuis Kafka : {log_df.count():,}")

events = to_silver_events(quality_flags(parse_events(bronze_from_kafka(log_df))).filter("_valid")) \
    .dropDuplicates(["event_id"])
events = business_events(events)
erased = pg.erased_keys()
if erased:
    events = events.withColumn("user_key", F.when(F.col("user_key").isin(erased),
                                 F.lit(None).cast("string")).otherwise(F.col("user_key")))
kpis = compute_kpis(events, "minute", args.logic_version).cache()
write(kpis, "gold", f"kpi_minute_v{args.logic_version}")
write_serving(kpis.select("window_start", "category", "vues", "paniers", "commandes", "payees",
                          "echecs", "sessions", "ca", "logic_version"),
              f"kpi_minute_v{args.logic_version}")

# Comparaison avant / après sur la ligne « Toutes »
old = (spark.read.format("jdbc").option("url", config.JDBC_URL).option("dbtable", "serving.kpi_minute")
       .options(**config.JDBC_PROPS).load())
def summary(df, label):
    s = df.filter("category = 'Toutes'").agg(F.sum("sessions").alias("sessions"), F.sum("vues").alias("vues"),
                                             F.sum("payees").alias("payees"), F.sum("ca").alias("ca")).first()
    conv = 100 * s["payees"] / s["sessions"] if s["sessions"] else 0
    print(f"{label:<28} sessions={s['sessions']:>10,}  vues={s['vues']:>11,}  conversion={conv:5.2f} %  CA={float(s['ca']):,.0f}")
v1 = compute_kpis(events, "minute", 1).cache()
summary(v1, "Même journal, logique v1")
summary(kpis, f"Même journal, logique v{args.logic_version}")


def measures(frame):
    row = frame.filter("category = 'Toutes'").agg(
        F.sum("sessions").alias("sessions"), F.sum("vues").alias("vues"),
        F.sum("payees").alias("payees"), F.sum("ca").alias("ca")).first().asDict()
    return {k: float(v or 0) for k, v in row.items()}


before, after = measures(v1), measures(kpis)
assert after["sessions"] <= before["sessions"], "Le filtre des robots ne doit pas augmenter les sessions"
assert after["payees"] == before["payees"], "Les robots ne doivent pas générer de paiements"
assert abs(after["ca"] - before["ca"]) < 0.005, "Le filtre des robots doit préserver le CA"
with connect() as conn, conn.cursor() as cur:
    cur.execute("""CREATE TABLE IF NOT EXISTS serving.replay_runs (
        run_at timestamptz DEFAULT now(), logic_version int, source text,
        sessions_v1 bigint,sessions_replay bigint,vues_v1 bigint,vues_replay bigint,
        payees bigint,ca numeric(16,2),source_messages bigint,mode text)""")
    cur.execute("GRANT SELECT ON serving.replay_runs TO app_user,bi_reader")
    cur.execute("""INSERT INTO serving.replay_runs
        (logic_version,source,sessions_v1,sessions_replay,vues_v1,vues_replay,payees,ca,source_messages,mode)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (args.logic_version,config.BUSINESS_SOURCE,before["sessions"],after["sessions"],before["vues"],
         after["vues"],after["payees"],after["ca"],log_df.count(),"swap" if args.swap else "comparaison"))
print("Contrôles du rejeu réussis : sessions non croissantes, paiements et CA conservés")

if args.swap:
    with connect() as conn, conn.cursor() as cur:
        v = args.logic_version
        # Conserve les vues, index et autorisations sur la table de service.
        cur.execute("LOCK TABLE serving.kpi_minute IN ACCESS EXCLUSIVE MODE")
        cur.execute("TRUNCATE serving.kpi_minute")
        cur.execute(f"""INSERT INTO serving.kpi_minute
            (window_start,category,vues,paniers,commandes,payees,echecs,sessions,ca,logic_version)
            SELECT window_start,category,vues,paniers,commandes,payees,echecs,sessions,ca,logic_version
            FROM serving.kpi_minute_v{v}""")
    print("Table de service basculée. Redémarrez stream-gold avec LOGIC_VERSION =", args.logic_version)
