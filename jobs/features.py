"""Feature engineering : une ligne par session ayant au moins un ajout au panier.

Question prédictive : « cette session panier va-t-elle aboutir à un paiement réussi ? »
(l'inverse : abandon de panier). Les features n'utilisent QUE des informations disponibles
avant le passage en caisse, et l'historique client est calculé « à date » (point-in-time)
pour éviter toute fuite de la cible.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common.spark import get_spark, read, write
from common.transforms import business_events

spark = get_spark("features")
# Les sessions « ELAN-demo-o-* » ont été fabriquées par l'ancien module de démonstration des alertes :
# achats tirés au hasard, durées fixes. Elles restent dans les ventes mais ne sont pas un comportement
# de navigation à apprendre ni à évaluer.
ev = (business_events(read(spark, "silver", "events")).filter(~F.col("is_bot"))
      .filter(F.col("session_id").isNull() | ~F.col("session_id").startswith("ELAN-demo-o-")))

t = F.col("event_type")
browse = ev.filter(t.isin("session_start", "page_view", "add_to_cart", "remove_from_cart"))
cart_delta = F.when(t == "add_to_cart", F.col("price") * F.col("qty")) \
              .when(t == "remove_from_cart", -F.col("price") * F.col("qty")).otherwise(0.0)

sess = browse.groupBy("session_id").agg(
    F.min("event_time").alias("debut"),
    F.max("event_time").alias("fin_navigation"),
    F.first("user_key", ignorenulls=True).alias("user_key"),
    F.first("device", ignorenulls=True).alias("device"),
    F.first("traffic_source", ignorenulls=True).alias("traffic_source"),
    F.sum((t == "page_view").cast("int")).alias("nb_vues"),
    F.countDistinct(F.when(t == "page_view", F.col("product_id"))).alias("nb_produits_distincts"),
    F.sum((t == "add_to_cart").cast("int")).alias("nb_ajouts"),
    F.sum((t == "remove_from_cart").cast("int")).alias("nb_retraits"),
    F.round(F.sum(cart_delta), 2).alias("valeur_panier"),
    F.max(F.when(t == "add_to_cart", F.col("price"))).alias("prix_max_panier"),
    F.mode(F.when(t == "add_to_cart", F.col("category"))).alias("categorie_principale"),
).filter("nb_ajouts > 0")

outcome = ev.groupBy("session_id").agg(
    F.max((t == "payment_succeeded").cast("int")).alias("label"),
    F.max((t == "order_created").cast("int")).alias("a_commande"))

f = (sess.join(outcome, "session_id", "left")
     .withColumn("duree_s", F.col("fin_navigation").cast("long") - F.col("debut").cast("long"))
     .withColumn("heure", F.hour("debut"))
     .withColumn("jour_semaine", F.dayofweek("debut"))
     .withColumn("week_end", F.col("jour_semaine").isin(1, 7).cast("int"))
     .withColumn("soiree", F.col("heure").between(19, 23).cast("int"))
     .withColumn("connecte", F.col("user_key").isNotNull().cast("int"))
     .withColumn("ratio_retrait", F.round(F.col("nb_retraits") / F.col("nb_ajouts"), 3)))

# Historique client à date (sessions précédentes uniquement : rowsBetween(..., -1))
w = Window.partitionBy("user_key").orderBy("debut", "session_id").rowsBetween(Window.unboundedPreceding, -1)
w_prev = Window.partitionBy("user_key").orderBy("debut")
f = (f.withColumn("hist_sessions_panier", F.when(F.col("connecte") == 1, F.count("*").over(w)).otherwise(0))
      .withColumn("jours_depuis_derniere_session",
                  F.when(F.col("connecte") == 1,
                         F.datediff("debut", F.lag("debut").over(w_prev)))))
# Compter seulement les paiements déjà observés avant le début de la session.
# Le label d'une session précédente peut encore être inconnu si les sessions se chevauchent.
timeline = (f.select("user_key", "session_id", F.col("debut").alias("at"))
            .withColumn("achat", F.lit(0)).withColumn("ordre", F.lit(0)))
payments = (ev.filter((t == "payment_succeeded") & F.col("user_key").isNotNull())
            .select("user_key", F.lit(None).cast("string").alias("session_id"), F.col("event_time").alias("at"))
            .withColumn("achat", F.lit(1)).withColumn("ordre", F.lit(1)))
history = (timeline.unionByName(payments)
           .withColumn("hist_achats", F.coalesce(F.sum("achat").over(
               Window.partitionBy("user_key").orderBy("at", "ordre").rowsBetween(Window.unboundedPreceding, -1)), F.lit(0)))
           .filter(F.col("session_id").isNotNull()).select("session_id", "hist_achats"))
f = (f.join(history, "session_id", "left")
     .withColumn("hist_achats", F.when(F.col("connecte") == 1, F.col("hist_achats")).otherwise(0))
     .withColumn("hist_taux_achat", F.round(F.col("hist_achats") /
                 F.when(F.col("hist_sessions_panier") != 0, F.col("hist_sessions_panier")), 3)))
last_event = ev.agg(F.max("event_time")).first()[0]
f = f.withColumn("label_mature", (F.col("label") == 1) |
                 (F.col("fin_navigation") < F.lit(last_event) - F.expr("INTERVAL 1 HOUR")))
f = (f.fillna({"hist_taux_achat": -1.0, "jours_depuis_derniere_session": -1, "label": 0, "a_commande": 0,
               "prix_max_panier": 0.0, "categorie_principale": "Inconnue"})
      .withColumn("date_session", F.to_date("debut")))

write(f, "gold", "session_features", partition_by=["date_session"])
stats = f.agg(F.count("*").alias("n"), F.avg("label").alias("taux")).first()
print(f"session_features : {stats['n']:,} sessions panier, taux de conversion {100 * stats['taux']:.1f} %")
