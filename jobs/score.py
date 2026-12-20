"""Scoring batch avec le modèle champion : risque d'abandon des paniers récents.

Résultat : gold.abandon_risk et serving.abandon_risk (sans donnée personnelle directe ;
la clé client est pseudonymisée, la relance marketing ne vise que les clients ayant consenti).
"""
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from common import config
from common.spark import exists, get_spark, read, write, write_serving
from common.transforms import pseudonymize

spark = get_spark("score")
model = PipelineModel.load(f"{config.LAKE_ROOT}/models/champion")
feat = read(spark, "gold", "session_features")
last_day = feat.agg(F.max("date_session")).first()[0]
recent = feat.filter(F.col("date_session") >= F.date_sub(F.lit(last_day), 1)).fillna(
    "inconnu", subset=["device", "traffic_source", "categorie_principale"])

scored = (model.transform(recent)
          .withColumn("proba_achat", F.round(vector_to_array("probability")[1], 4))
          .withColumn("risque_abandon", F.round(1 - F.col("proba_achat"), 4))
          .withColumn("niveau_risque", F.when(F.col("risque_abandon") >= 0.7, "élevé")
                      .when(F.col("risque_abandon") >= 0.4, "moyen").otherwise("faible")))

if config.BUSINESS_SOURCE == "commerce":
    # Vérifier la préférence actuelle dans la source : un retrait de consentement
    # ou une désactivation doit s'appliquer même si le CDC est encore en retard.
    users = (spark.read.format("jdbc").option("url", config.JDBC_URL.rsplit('/',1)[0] + '/elan_commerce')
             .option("dbtable", "public.users").options(**config.JDBC_PROPS).load())
    consent = users.select(pseudonymize(-F.col("id")).alias("user_key"),
        (F.col("consent_marketing") & F.col("active") & F.col("deleted_at").isNull()).alias("consent_marketing"))
    scored = scored.join(consent, "user_key", "left")
elif exists(spark, "silver", "customers"):
    consent = read(spark, "silver", "customers").select("user_key", "consent_marketing")
    scored = scored.join(consent, "user_key", "left")
else:
    scored = scored.withColumn("consent_marketing", F.lit(None).cast("boolean"))

out = scored.select("session_id", "user_key", "date_session", "device", "traffic_source", "categorie_principale",
                    "valeur_panier", "nb_ajouts", "proba_achat", "risque_abandon", "niveau_risque",
                    F.coalesce("consent_marketing", F.lit(False)).alias("relance_autorisee"),
                    F.col("label").alias("a_achete_reel"))
write(out, "gold", "abandon_risk")
write_serving(out.drop("user_key"), "abandon_risk")
out.groupBy("niveau_risque").agg(F.count("*").alias("sessions"), F.round(F.avg("valeur_panier"), 2).alias("panier_moyen"),
                                 F.round(F.avg("a_achete_reel"), 3).alias("taux_achat_reel")).show()
