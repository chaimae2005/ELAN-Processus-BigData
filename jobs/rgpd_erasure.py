"""Droit à l'effacement (article 17 RGPD / loi 09-08) : traite les demandes en attente.

Pour chaque client ayant demandé l'effacement depuis la page Profil :
  1. PostgreSQL : le compte est anonymisé (nom, e-mail, ville, année de naissance, mot de passe) ;
     la modification part dans le CDC, donc Silver est mis à jour par le flux ;
  2. Lakehouse : suppression du client dans silver.customers et gold.customer_profiles,
     dé-liaison (user_key = NULL) dans silver.events / silver.orders / gold.session_features,
     masquage du user_id dans les messages Bronze et suppression des messages CDC « users » ;
  3. second passage sur Bronze pour les demandes des 35 derniers jours : retire un message CDC
     « users » arrivé pendant ou après le premier passage. Dans Kafka, les topics « users » sont
     compactés (docker/kafka-init.sh) : la version anonymisée remplace les précédentes ;
  4. VACUUM des tables Delta touchées : les anciens fichiers sont physiquement supprimés
     après la durée de rétention (7 jours), ce qui borne le temps d'effacement réel.
Les agrégats (KPI, cube) restent exacts : ils ne contiennent aucune donnée personnelle.
"""
from pyspark.sql import functions as F
import contextlib
import psycopg2

from common import config
from common.pg import connect
from common.spark import exists, get_spark, read, write
from common.transforms import pseudonymize

spark = get_spark("rgpd-erasure")
with connect() as conn, conn.cursor() as cur:
    cur.execute("CREATE TABLE IF NOT EXISTS serving.erased_subjects (user_key text PRIMARY KEY, erased_at timestamptz DEFAULT now())")
    cur.execute("REVOKE ALL ON serving.erased_subjects FROM app_user,bi_reader")


@contextlib.contextmanager
def commerce_connect():
    conn = psycopg2.connect(**{**config.PG, "dbname": "elan_commerce"})
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def rewrite(layer, table, condition, updates=None, delete=False):
    """UPDATE / DELETE Delta ; en Parquet (tests) réécriture complète de la table."""
    if not exists(spark, layer, table):
        return 0
    df = read(spark, layer, table)
    n = df.filter(condition).count()
    if n == 0:
        return 0
    if config.LAKE_FORMAT == "delta":
        from delta.tables import DeltaTable

        t = DeltaTable.forPath(spark, config.path(layer, table))
        t.delete(condition) if delete else t.update(condition, updates)
    else:
        if delete:
            out = df.filter(~F.coalesce(condition, F.lit(False)))  # NULL = ne pas supprimer
        else:
            out = df
            for col, expr in updates.items():
                out = out.withColumn(col, F.when(condition, expr).otherwise(F.col(col)))
        out = out.localCheckpoint()
        parts = [c for c in ("event_date", "date_session", "topic", "ingest_date") if c in out.columns]
        write(out, layer, table, partition_by=parts or None)
    return n


with connect() as conn, conn.cursor() as cur:
    cur.execute("SELECT id, user_id FROM app.rgpd_requests WHERE kind='effacement' AND status='en attente'")
    requests = [(rid, uid, False) for rid, uid in cur.fetchall()]
with commerce_connect() as conn, conn.cursor() as cur:
    cur.execute("SELECT id,user_id FROM public.rgpd_requests WHERE status='en attente'")
    requests += [(rid, uid, True) for rid, uid in cur.fetchall()]
print(f"{len(requests)} demande(s) d'effacement en attente")


def purge_late_messages():
    """Supprime de Bronze les messages « users » encore nominatifs des clients déjà effacés."""
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""SELECT DISTINCT user_id FROM app.rgpd_requests WHERE kind='effacement'
                       AND status='traitée' AND processed_at > now() - interval '35 days'""")
        done = {"pg.app.users": [str(r[0]) for r in cur.fetchall()]}
    with commerce_connect() as conn, conn.cursor() as cur:
        cur.execute("""SELECT DISTINCT user_id FROM public.rgpd_requests
                       WHERE status='traitée' AND processed_at > now() - interval '35 days'""")
        done["commerce.public.users"] = [str(r[0]) for r in cur.fetchall()]
    for topic, ids in done.items():
        if not ids:
            continue
        after_mail = F.get_json_object("value", "$.after.email")
        before_mail = F.get_json_object("value", "$.before.email")
        nominative = (F.coalesce(~after_mail.startswith("supprime-"), F.lit(False))
                      | F.coalesce(~before_mail.startswith("supprime-"), F.lit(False)))
        n = rewrite("bronze", "kafka_raw",
                    (F.col("topic") == topic) & nominative
                    & (F.coalesce(F.get_json_object("value", "$.after.id").isin(ids), F.lit(False))
                       | F.coalesce(F.get_json_object("value", "$.before.id").isin(ids), F.lit(False))),
                    delete=True)
        print(f"Second passage Bronze, {topic} : {n} message(s) nominatif(s) supprimé(s)")

for req_id, user_id, commerce in requests:
    lake_id = -user_id if commerce else user_id
    key = spark.range(1).select(pseudonymize(F.lit(lake_id)).alias("k")).first()["k"]
    with connect() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO serving.erased_subjects(user_key) VALUES (%s) ON CONFLICT DO NOTHING", (key,))
    uid, raw_uid = str(lake_id), str(user_id)
    target_connect = commerce_connect if commerce else connect
    sessions = ([r[0] for r in read(spark, "silver", "events").filter(F.col("user_key") == key)
                 .select("session_id").distinct().collect()] if exists(spark, "silver", "events") else [])
    with target_connect() as conn, conn.cursor() as cur:
        if commerce:
            cur.execute("""UPDATE public.users SET nom='Utilisateur supprimé',email='supprime-'||id||'@invalid',
                password_hash='!',city=NULL,birth_year=NULL,consent_marketing=false,active=false,
                deleted_at=now() WHERE id=%s""", (user_id,))
        else:
            cur.execute("""UPDATE app.users SET full_name='Utilisateur supprimé', email='supprime-'||id||'@invalid',
                         password_hash='!', city=NULL, birth_year=NULL, consent_marketing=FALSE, active=FALSE,
                         deleted_at=now() WHERE id=%s""", (user_id,))
    report = {
        "silver.customers": rewrite("silver", "customers", F.col("user_key") == key, delete=True),
        "gold.customer_profiles": rewrite("gold", "customer_profiles", F.col("user_key") == key, delete=True),
        "silver.events": rewrite("silver", "events", F.col("user_key") == key, {"user_key": F.lit(None).cast("string")}),
        "silver.orders": rewrite("silver", "orders", F.col("user_key") == key, {"user_key": F.lit(None).cast("string")}),
        "gold.session_features": rewrite("gold", "session_features", F.col("user_key") == key,
                                         {"user_key": F.lit(None).cast("string")}),
        "gold.abandon_risk": rewrite("gold", "abandon_risk", F.col("user_key") == key, delete=True),
        "bronze.kafka_raw (CDC users)": rewrite(
            "bronze", "kafka_raw",
            (F.col("topic") == ("commerce.public.users" if commerce else "pg.app.users"))
            & ((F.get_json_object("value", "$.after.id") == raw_uid)
               | (F.get_json_object("value", "$.before.id") == raw_uid)),
            delete=True),
        "bronze.kafka_raw (événements)": rewrite(
            "bronze", "kafka_raw",
            (F.col("topic") == config.EVENTS_TOPIC) & (F.get_json_object("value", "$.user_id") == uid),
            {"value": F.regexp_replace("value", r'"user_id":\s*-?\d+', '"user_id": null')}),
        "silver.quarantine_events": rewrite(
            "silver", "quarantine_events", F.get_json_object("_raw", "$.user_id") == uid,
            {"_raw": F.regexp_replace("_raw", r'"user_id":\s*-?\d+', '"user_id": null')}),
    }
    # La maintenance quotidienne applique VACUUM après 7 jours. Un VACUUM immédiat
    # après chaque demande ne peut pas encore supprimer ces anciens fichiers.
    detail = "; ".join(f"{k}={v}" for k, v in report.items())
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('serving.abandon_risk')")
        if cur.fetchone()[0] and sessions:
            cur.execute("DELETE FROM serving.abandon_risk WHERE session_id=ANY(%s)", (sessions,))
    with target_connect() as conn, conn.cursor() as cur:
        request_table = "public.rgpd_requests" if commerce else "app.rgpd_requests"
        cur.execute(f"UPDATE {request_table} SET status='traitée', processed_at=now(), detail=%s WHERE id=%s",
                    (detail, req_id))
        if commerce:
            cur.execute("INSERT INTO public.audit_log(user_id,action,target) VALUES (%s,'EFFACEMENT_RGPD',%s)",
                        (user_id, f"demande {req_id} : {detail}"))
        else:
            cur.execute("INSERT INTO app.audit_log(actor, action, detail) VALUES ('job rgpd_erasure', 'effacement', %s)",
                        (f"demande {req_id} : {detail}",))
    print(f"Demande {req_id} (client {user_id}) traitée : {detail}")

purge_late_messages()
