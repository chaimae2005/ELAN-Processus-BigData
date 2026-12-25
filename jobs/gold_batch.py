"""Silver -> Gold (batch orchestré par Airflow) : indicateurs journaliers, entonnoir,
cube analytique Spark SQL et profils clients, puis publication dans la couche de service.
"""
from pyspark.sql import functions as F

from common import config
from common.spark import exists, get_spark, read, write, write_serving
from common.transforms import business_events, compute_kpis, with_refused_status

spark = get_spark("gold-batch")
events = business_events(read(spark, "silver", "events"))
if config.LOGIC_VERSION >= 2:
    events_biz = events.filter(~F.col("is_bot"))
else:
    events_biz = events

# ---------------------------------------------------------------- 1. KPI journaliers
daily = (compute_kpis(events, "day", config.LOGIC_VERSION)
         .withColumn("jour", F.to_date("window_start")).drop("window_start")
         .withColumn("tentatives", F.col("payees") + F.col("echecs"))
         .withColumn("taux_echec_pct", F.round(100 * F.col("echecs") / F.when(F.col("tentatives") != 0, F.col("tentatives")), 2))
         .withColumn("conversion_pct", F.round(100 * F.col("payees") / F.when(F.col("sessions") != 0, F.col("sessions")), 2))
         .withColumn("panier_moyen", F.round(F.col("ca") / F.when(F.col("payees") != 0, F.col("payees")), 2)))
write(daily, "gold", "kpi_daily")

# ---------------------------------------------------------------- 2. Entonnoir par session
sessions = (events_biz.groupBy("session_id").agg(
    F.to_date(F.min("event_time")).alias("jour"),
    F.first("device", ignorenulls=True).alias("device"),
    F.first("traffic_source", ignorenulls=True).alias("traffic_source"),
    F.max((F.col("event_type") == "page_view").cast("int")).alias("a_vu"),
    F.max((F.col("event_type") == "add_to_cart").cast("int")).alias("a_ajoute"),
    F.max((F.col("event_type") == "order_created").cast("int")).alias("a_commande"),
    F.max((F.col("event_type") == "payment_succeeded").cast("int")).alias("a_paye"),
))
funnel = (sessions.groupBy("jour", "device", "traffic_source").agg(
    F.count("*").alias("sessions"), F.sum("a_vu").alias("visites_produit"),
    F.sum("a_ajoute").alias("ajouts_panier"), F.sum("a_commande").alias("commandes"),
    F.sum("a_paye").alias("paiements")))
write(funnel, "gold", "funnel_daily")

# ---------------------------------------------------------------- 3. Cube analytique (Spark SQL)
if exists(spark, "silver", "orders") and exists(spark, "silver", "order_lines"):
    for table, key in [("orders", "id"), ("order_lines", "order_id"), ("products", "id")]:
        df = read(spark, "silver", table)
        if config.BUSINESS_SOURCE == "commerce":
            df = df.filter(F.col(key).startswith("ELAN-"))
        if table == "orders" and exists(spark, "silver", "payments"):
            df = with_refused_status(df, read(spark, "silver", "payments"))
        df.createOrReplaceTempView(table)
    sessions.createOrReplaceTempView("sessions")
    cube = spark.sql("""
        WITH ventes AS (
          SELECT o.id AS order_id,
                 date_format(o.created_at, 'yyyy-MM') AS mois,
                 coalesce(l.category, p.category, 'Inconnue') AS categorie,
                 coalesce(o.payment_method, 'inconnu') AS moyen_paiement,
                 coalesce(s.device, 'inconnu') AS appareil,
                 coalesce(o.city, 'inconnue') AS ville,
                 o.status,
                 l.qty * l.unit_price AS montant
          FROM orders o
          JOIN order_lines l ON l.order_id = o.id
          LEFT JOIN products p ON p.id = l.product_id
          LEFT JOIN sessions s ON s.session_id = o.session_id
          WHERE coalesce(o._op, 'c') <> 'd' AND coalesce(l._op, 'c') <> 'd'
        )
        SELECT coalesce(mois, 'Tous') AS mois,
               coalesce(categorie, 'Toutes') AS categorie,
               coalesce(moyen_paiement, 'Tous') AS moyen_paiement,
               coalesce(appareil, 'Tous') AS appareil,
               coalesce(ville, 'Toutes') AS ville,
               grouping_id(mois, categorie, moyen_paiement, appareil, ville) AS niveau_agregation,
               count(DISTINCT order_id) AS commandes,
               count(DISTINCT CASE WHEN status = 'payée' THEN order_id END) AS commandes_payees,
               count(DISTINCT CASE WHEN status = 'paiement refusé' THEN order_id END) AS commandes_refusees,
               round(sum(CASE WHEN status = 'payée' THEN montant ELSE 0 END), 2) AS chiffre_affaires,
               round(sum(CASE WHEN status = 'payée' THEN montant ELSE 0 END)
                     / nullif(count(DISTINCT CASE WHEN status = 'payée' THEN order_id END), 0), 2) AS panier_moyen
        FROM ventes
        GROUP BY CUBE (mois, categorie, moyen_paiement, appareil, ville)
    """)
    write(cube, "gold", "sales_cube")
    write_serving(cube, "sales_cube")

    # ------------------------------------------------------------ 4. Profils clients (RFM)
    customers = spark.sql("""
        SELECT user_key,
               count(*) AS nb_commandes,
               sum(CASE WHEN status = 'payée' THEN 1 ELSE 0 END) AS nb_payees,
               round(sum(CASE WHEN status = 'payée' THEN total ELSE 0 END), 2) AS montant_total,
               round(avg(CASE WHEN status = 'payée' THEN total END), 2) AS panier_moyen,
               round(sum(CASE WHEN status = 'paiement refusé' THEN 1 ELSE 0 END) / count(*), 3) AS taux_refus,
               datediff(current_date(), max(created_at)) AS recence_jours
        FROM orders WHERE user_key IS NOT NULL AND coalesce(_op, 'c') <> 'd'
        GROUP BY user_key
        HAVING max(created_at) >= add_months(current_date(), -36)  -- rétention RGPD : 3 ans
    """).withColumn(
        "segment",
        F.when((F.col("recence_jours") <= 30) & (F.col("nb_payees") >= 3), "Fidèle")
         .when(F.col("recence_jours") <= 30, "Actif")
         .when(F.col("recence_jours") <= 90, "À relancer")
         .otherwise("Inactif"))
    write(customers, "gold", "customer_profiles")
    write_serving(customers.groupBy("segment").agg(
        F.count("*").alias("clients"), F.round(F.avg("montant_total"), 2).alias("montant_moyen"),
        F.round(F.avg("nb_payees"), 2).alias("commandes_moyennes")), "customer_segments")

write_serving(daily, "kpi_daily")
write_serving(funnel, "funnel_daily")
# Vue « une ligne par étape » pour le graphique entonnoir de Superset
from common.pg import connect  # noqa: E402

with connect() as conn, conn.cursor() as cur:
    steps = [("1. Sessions", "sessions"), ("2. Vues produit", "visites_produit"), ("3. Ajouts panier", "ajouts_panier"),
             ("4. Commandes", "commandes"), ("5. Paiements", "paiements")]
    cur.execute("CREATE OR REPLACE VIEW serving.v_funnel_etapes AS " + " UNION ALL ".join(
        f"SELECT jour, device, traffic_source, '{label}' AS etape, {col} AS valeur FROM serving.funnel_daily"
        for label, col in steps))
    cur.execute("GRANT SELECT ON serving.v_funnel_etapes TO bi_reader, app_user")
print("Gold batch terminé :", daily.count(), "lignes kpi_daily,", funnel.count(), "lignes funnel_daily")
