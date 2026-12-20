"""Entraînement et évaluation Spark MLlib, suivi MLflow.

Trois modèles comparés (régression logistique, forêt aléatoire, gradient boosting),
découpage temporel (les 20 % de jours les plus récents servent de test), pondération des
classes, métriques AUC ROC / AUC PR / F1 / précision / rappel. Le meilleur modèle (AUC PR)
est enregistré dans le registre MLflow avec l'alias « champion ».
"""
import json
import os
import shutil
import tempfile

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

from common import config, pg
from common.spark import get_spark, read, write, write_serving

MODEL_NAME = "elan_conversion_panier"
CATEGORICAL = ["device", "traffic_source", "categorie_principale"]
NUMERIC = ["nb_vues", "nb_produits_distincts", "nb_ajouts", "nb_retraits", "valeur_panier", "prix_max_panier",
           "duree_s", "heure", "jour_semaine", "week_end", "soiree", "connecte", "ratio_retrait",
           "hist_sessions_panier", "hist_achats", "hist_taux_achat", "jours_depuis_derniere_session"]

spark = get_spark("train-model")
mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "file:/tmp/mlruns"))
mlflow.set_experiment("elan-abandon-panier")

df = read(spark, "gold", "session_features").fillna("inconnu", subset=CATEGORICAL)
if "label_mature" in df.columns:
    df = df.filter("label_mature")
dates = sorted(r[0] for r in df.select("date_session").distinct().collect())
if len(dates) < 5:
    raise RuntimeError("Au moins 5 jours sont nécessaires au découpage train/validation/test. Chargez un historique.")
split_date = dates[int(len(dates) * 0.6)]
test_date = dates[int(len(dates) * 0.8)]
train = df.filter(F.col("date_session") < split_date)
validation = df.filter((F.col("date_session") >= split_date) & (F.col("date_session") < test_date)).cache()
test = df.filter(F.col("date_session") >= test_date)

# pondération : la classe minoritaire compte autant que la majoritaire
pos = train.agg(F.avg("label")).first()[0]
if pos is None or not 0 < pos < 1:
    raise RuntimeError("Le train doit contenir des paniers convertis et abandonnés. Augmentez l'historique.")
for name, part in [("validation", validation), ("test", test)]:
    if part.select("label").distinct().count() != 2:
        raise RuntimeError(f"La partition {name} doit contenir les deux classes.")
train = train.withColumn("poids", F.when(F.col("label") == 1, 0.5 / pos).otherwise(0.5 / (1 - pos)))
train, test = train.cache(), test.cache()
n_train, n_test = train.count(), test.count()
print(f"Train : {n_train:,} sessions (< {split_date})  Test : {n_test:,} sessions  Taux positif train : {pos:.3f}")

indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
encoder = OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL], outputCols=[f"{c}_ohe" for c in CATEGORICAL])
assembler = VectorAssembler(inputCols=NUMERIC + [f"{c}_ohe" for c in CATEGORICAL], outputCol="features_raw")
scaler = StandardScaler(inputCol="features_raw", outputCol="features")

quick = os.environ.get("ML_QUICK", "false").lower() == "true"
candidates = {
    "regression_logistique": LogisticRegression(labelCol="label", featuresCol="features", weightCol="poids",
                                                maxIter=15 if quick else 60, regParam=0.01, elasticNetParam=0.0),
    "foret_aleatoire": RandomForestClassifier(labelCol="label", featuresCol="features", weightCol="poids",
                                              numTrees=20 if quick else 80, maxDepth=5 if quick else 8, seed=42),
    "gradient_boosting": GBTClassifier(labelCol="label", featuresCol="features", weightCol="poids",
                                       maxIter=8 if quick else 40, maxDepth=3 if quick else 5, stepSize=0.1, seed=42),
}

auc_roc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
auc_pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")


def metric(pred, name):
    return MulticlassClassificationEvaluator(labelCol="label", metricName=name).evaluate(pred)


results = []
for name, clf in candidates.items():
    with mlflow.start_run(run_name=name) as run:
        pipe = Pipeline(stages=indexers + [encoder, assembler, scaler, clf])
        model = pipe.fit(train)
        pred = model.transform(test).cache()
        m = {
            "validation_auc_pr": auc_pr.evaluate(model.transform(validation)),
            "auc_roc": auc_roc.evaluate(pred),
            "auc_pr": auc_pr.evaluate(pred),
            "accuracy": metric(pred, "accuracy"),
            "f1": metric(pred, "f1"),
            "rappel_achat": MulticlassClassificationEvaluator(labelCol="label", metricName="recallByLabel",
                                                              metricLabel=1.0).evaluate(pred),
            "precision_achat_1": MulticlassClassificationEvaluator(labelCol="label", metricName="precisionByLabel",
                                                                   metricLabel=1.0).evaluate(pred),
        }
        cm = pred.groupBy("label", "prediction").count().collect()
        mlflow.log_params({"modele": name, "split_date": str(split_date), "test_date": str(test_date),
                           "selection": "validation_auc_pr", "quick": quick, "n_train": n_train, "n_test": n_test,
                           "business_source": config.BUSINESS_SOURCE, "n_validation": validation.count(),
                           "features": ",".join(NUMERIC + CATEGORICAL), "logic_version": config.LOGIC_VERSION,
                           **{k: str(v) for k, v in clf.extractParamMap().items() if k.name in
                              ("maxIter", "maxDepth", "numTrees", "regParam", "stepSize")}})
        mlflow.log_metrics(m)
        with tempfile.TemporaryDirectory() as tmp:
            p = os.path.join(tmp, "matrice_confusion.json")
            json.dump([{"label": r["label"], "prediction": r["prediction"], "n": r["count"]} for r in cm], open(p, "w"))
            mlflow.log_artifact(p)
            last = model.stages[-1]
            if hasattr(last, "featureImportances"):
                attrs = pred.schema["features_raw"].metadata.get("ml_attr", {}).get("attrs", {})
                indexed = {a["idx"]: a["name"] for group in attrs.values() for a in group}
                imp = last.featureImportances.toArray().tolist()
                names = [indexed.get(i, f"feature_{i}") for i in range(len(imp))]
                p2 = os.path.join(tmp, "importance_features.json")
                json.dump(sorted(zip(names, imp), key=lambda x: -x[1])[:20], open(p2, "w"), indent=1)
                mlflow.log_artifact(p2)
        mlflow.spark.log_model(model, "model", dfs_tmpdir=f"{config.LAKE_ROOT}/tmp/mlflow",
                               pip_requirements=["pyspark==3.5.3", "delta-spark==3.2.1"])
        print(f"{name:<22} AUC ROC={m['auc_roc']:.3f}  AUC PR={m['auc_pr']:.3f}  F1={m['f1']:.3f}  "
              f"rappel achat={m['rappel_achat']:.3f}")
        results.append({"modele": name, "run_id": run.info.run_id, **m})
        pred.unpersist()
        model.write().overwrite().save(f"{config.LAKE_ROOT}/models/{name}")

best = max(results, key=lambda r: r["validation_auc_pr"])
client = MlflowClient()
version = mlflow.register_model(f"runs:/{best['run_id']}/model", MODEL_NAME)
client.set_registered_model_alias(MODEL_NAME, "champion", version.version)
print(f"Champion : {best['modele']} (version {version.version} du modèle {MODEL_NAME})")

# copie du champion dans le lakehouse pour le scoring batch
src = f"{config.LAKE_ROOT}/models/{best['modele']}"
dst = f"{config.LAKE_ROOT}/models/champion"
shutil.rmtree(dst, ignore_errors=True)
shutil.copytree(src, dst)

metrics_df = (spark.createDataFrame([{**r, "champion": r["modele"] == best["modele"]} for r in results])
              .withColumn("entraine_le", F.current_timestamp())
              .withColumn("training_source", F.lit(config.BUSINESS_SOURCE)))
with pg.connect() as conn, conn.cursor() as cur:
    cur.execute("SELECT to_regclass('serving.model_metrics')")
    if cur.fetchone()[0]:
        cur.execute("ALTER TABLE serving.model_metrics ADD COLUMN IF NOT EXISTS training_source text NOT NULL DEFAULT 'all'")
write(metrics_df, "gold", "model_metrics", mode="append")
write_serving(metrics_df, "model_metrics", mode="append")
