"""Orchestration de la plateforme décisionnelle ELAN.

DAG principal « elan_chaine_complete » (quotidien, déclenchable à la main pour la démo) :

  controle_ingestion ─► gold_batch ─► qualite ─► features ─► entrainement (MLflow) ─► porte_qualite_modele ─► scoring
                                 └► catalogue
  puis, même si une étape précédente a échoué : rgpd_effacement ─► rgpd_retention_maintenance

La tâche « bilan_chaine » met l'exécution en échec si une étape a échoué : le RGPD est toujours
traité, mais une erreur du ML ou de la qualité reste visible.

DAG « elan_gold_horaire » : rafraîchit Gold + qualité toutes les heures.
DAG « elan_rejeu_kappa » : retraitement depuis Kafka après un changement de logique (manuel).
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.models.param import Param
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

SUBMIT = "sh /opt/jobs/submit.sh"
DEFAULTS = {
    "owner": "trinome-elan",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}


def spark_task(task_id: str, job: str, args: str = "", extra_env: dict | None = None, **kw) -> BashOperator:
    """Soumet un job PySpark au cluster Spark (driver dans le scheduler Airflow)."""
    return BashOperator(task_id=task_id, bash_command=f"{SUBMIT} {job} {args}", env=extra_env or {},
                        append_env=True, **kw)


def _pg():
    import psycopg2

    return psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"), dbname="ecommerce", user="spark_writer",
                            password=os.environ["SPARK_DB_PASSWORD"])


def controle_ingestion(**_):
    """Vérifie que Debezium tourne et que le flux Silver a été alimenté récemment."""
    status = requests.get("http://connect:8083/connectors/pg-ecommerce-cdc/status", timeout=10).json()
    state = status["connector"]["state"]
    tasks = [t["state"] for t in status.get("tasks", [])]
    if state != "RUNNING" or not tasks or any(t != "RUNNING" for t in tasks):
        raise AirflowException(f"Connecteur Debezium : {state} {tasks}")
    commerce_cdc = requests.get("http://connect:8083/connectors/commerce-cdc/status", timeout=10)
    commerce_cdc.raise_for_status()
    commerce_cdc = commerce_cdc.json()
    if commerce_cdc["connector"]["state"] != "RUNNING" or not commerce_cdc.get("tasks") or any(
        t["state"] != "RUNNING" for t in commerce_cdc["tasks"]
    ):
        raise AirflowException("Le connecteur CDC de la boutique ELAN n'est pas RUNNING")
    with _pg() as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('serving.pipeline_runtime')")
        runtime_table = cur.fetchone()[0]
        if runtime_table:
            cur.execute("""SELECT count(*) FROM serving.pipeline_runtime WHERE query_name IN ('bronze','silver','gold')
                AND active AND updated_at > now()-interval '2 minutes'""")
            if cur.fetchone()[0] != 3:
                raise AirflowException("Les trois flux du médaillon ne sont pas actifs ou leur heartbeat a expiré")
        cur.execute("SELECT updated_at > now() - interval '15 minutes', rows_in, rows_invalid "
                    "FROM serving.stream_health WHERE query_name='silver_events'")
        row = cur.fetchone()
    if not row or (not row[0] and not runtime_table):
        raise AirflowException("Le flux Bronze -> Silver n'a rien produit depuis 15 minutes")
    root = os.environ.get("LAKE_ROOT", "/lake")
    for table in ("events", "orders", "order_lines", "products", "customers"):
        log = os.path.join(root, "silver", table, "_delta_log")
        if not os.path.isdir(log) or not any(n.endswith(".json") for n in os.listdir(log)):
            raise AirflowException(f"Table Silver {table} pas encore alimentée, attendre le premier lot CDC")
    print(f"Debezium RUNNING, dernier micro-lot Silver : {row[1]} lignes dont {row[2]} en quarantaine")


def porte_qualite_modele(**_):
    """Bloque le scoring si le champion ne dépasse pas le seuil minimal (AUC ROC >= 0,65)."""
    from mlflow.tracking import MlflowClient

    client = MlflowClient(os.environ.get("MLFLOW_TRACKING_URI"))
    mv = client.get_model_version_by_alias("elan_conversion_panier", "champion")
    run = client.get_run(mv.run_id)
    auc = run.data.metrics["auc_roc"]
    print(f"Champion v{mv.version} ({run.data.params.get('modele')}) : AUC ROC = {auc:.3f}")
    if auc < 0.65:
        raise AirflowException(f"AUC ROC {auc:.3f} < 0,65 : modèle refusé, scoring non publié")


def bilan_chaine(**_):
    raise AirflowException("Au moins une étape de la chaîne a échoué : consulter les tâches en rouge")


with DAG(
    dag_id="elan_chaine_complete",
    description="Ingestion contrôlée -> Gold -> qualité -> ML (MLflow) -> scoring -> catalogue -> RGPD",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["elan", "lakehouse", "mlops"],
) as dag:
    check = PythonOperator(task_id="controle_ingestion", python_callable=controle_ingestion)

    with TaskGroup("lakehouse_gold") as gold:
        gold_batch = spark_task("gold_batch", "gold_batch.py")
        qualite = spark_task("qualite_great_expectations", "quality_report.py")
        gold_batch >> qualite

    with TaskGroup("machine_learning") as ml:
        features = spark_task("features", "features.py")
        train = spark_task("entrainement_mllib_mlflow", "train_model.py", execution_timeout=timedelta(minutes=90))
        gate = PythonOperator(task_id="porte_qualite_modele", python_callable=porte_qualite_modele)
        score = spark_task("scoring_abandon_panier", "score.py")
        features >> train >> gate >> score

    catalogue = spark_task("catalogue_metadonnees", "catalog.py")

    with TaskGroup("gouvernance_rgpd") as rgpd:
        # Un droit des personnes ne doit pas dépendre de la réussite du ML ou de la qualité.
        erasure = spark_task("rgpd_effacement", "rgpd_erasure.py", trigger_rule="all_done")
        retention = spark_task("rgpd_retention_maintenance", "rgpd_retention.py")
        erasure >> retention

    check >> gold >> ml
    gold >> catalogue
    [score, catalogue] >> erasure

    bilan = PythonOperator(task_id="bilan_chaine", python_callable=bilan_chaine, trigger_rule="one_failed", retries=0)
    [check, gold_batch, qualite, features, train, gate, score, catalogue, erasure, retention] >> bilan

with DAG(
    dag_id="elan_gold_horaire",
    description="Rafraîchissement horaire de Gold et des contrôles qualité",
    start_date=datetime(2026, 12, 1),
    schedule="15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["elan", "lakehouse"],
) as dag_hourly:
    spark_task("gold_batch", "gold_batch.py") >> spark_task("qualite", "quality_report.py")

with DAG(
    dag_id="elan_rejeu_kappa",
    description="Retraitement depuis le journal Kafka avec une nouvelle version de logique (démo Kappa)",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULTS,
    params={"logic_version": Param(2, type="integer", minimum=1, maximum=2)},
    tags=["elan", "kappa"],
) as dag_replay:
    spark_task("rejeu_depuis_kafka", "replay.py",
               "--logic-version {{ params.logic_version }}",
               execution_timeout=timedelta(hours=2))
