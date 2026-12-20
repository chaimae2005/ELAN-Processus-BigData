"""Lecture des résultats du lakehouse avec le rôle applicatif, séparée de l'OLTP ELAN."""
import os
import psycopg2
import psycopg2.extras
import urllib.request
import urllib.parse
import json
import base64
import uuid


def lire(sql, params=None):
    with psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"),
                          dbname=os.environ.get("BIGDATA_DB", "ecommerce"), user="app_user",
                          password=os.environ["APP_DB_PASSWORD"], connect_timeout=5) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]


def table(sql, params=None):
    try:
        return lire(sql, params)
    except psycopg2.Error as exc:
        if exc.pgcode == "42P01":  # undefined_table, avant la première publication
            return []
        raise


def _airflow_request(dag, suffix="", body=None):
    if dag not in ("elan_chaine_complete", "elan_rejeu_kappa"):
        raise ValueError("Traitement non autorisé")
    token = base64.b64encode(("admin:" + os.environ["AIRFLOW_ADMIN_PASSWORD"]).encode()).decode()
    url = f"http://airflow-webserver:8080/api/v1/dags/{dag}/dagRuns"
    request = urllib.request.Request(url + suffix, data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Basic " + token, "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.load(response)


def airflow(dag, trigger=False):
    if not trigger:
        return _airflow_request(dag, "?limit=20&order_by=-execution_date")
    if dag not in ("elan_chaine_complete", "elan_rejeu_kappa"):
        raise ValueError("Traitement non autorisé")
    # Sérialiser les clics de plusieurs onglets/utilisateurs : un traitement
    # déjà en attente ou en cours est réutilisé au lieu de créer une file de doublons.
    with psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"),
                          dbname=os.environ.get("BIGDATA_DB", "ecommerce"), user="app_user",
                          password=os.environ["APP_DB_PASSWORD"], connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("elan-airflow-" + dag,))
            runs = airflow(dag).get("dag_runs", [])
            active = next((r for r in runs if r["state"] in ("queued", "running")), None)
            if active:
                return {**active, "already_active": True}
            return _airflow_request(dag, body={"dag_run_id": "interface_" + uuid.uuid4().hex, "conf": {}})


def airflow_tasks(dag, run_id):
    return _airflow_request(dag, "/" + urllib.parse.quote(run_id, safe="") + "/taskInstances").get("task_instances", [])
