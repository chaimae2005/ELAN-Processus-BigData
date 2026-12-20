"""Contrôle non destructif : HTTP, CDC, qualité, Gold et modèles réellement publiés.

docker compose exec -T commerce-webapp python /tmp/verifier_plateforme.py --batch
Copier d'abord ce script dans le conteneur avec docker compose cp.
"""
import argparse
import datetime
import json
import os
import urllib.request

import psycopg2

ap = argparse.ArgumentParser()
ap.add_argument("--batch", action="store_true", help="exige aussi cube, catalogue et métriques ML")
args = ap.parse_args()
results = {}

for name, url in {
    "boutique": "http://boutique:8000/api/sante",
    "espace_pro": "http://commerce-webapp:8501/_stcore/health",
    "mlflow": "http://mlflow:5000/health",
    "grafana": "http://grafana:3000/api/health",
    "superset": "http://superset:8088/health",
}.items():
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            results[name] = {"ok": response.status == 200}
    except Exception as exc:
        results[name] = {"ok": False, "detail": str(exc)}
try:
    with urllib.request.urlopen("http://connect:8083/connectors/commerce-cdc/status", timeout=10) as response:
        status = json.load(response)
    results["cdc"] = {"ok": status["connector"]["state"] == "RUNNING" and bool(status.get("tasks"))
                      and all(t["state"] == "RUNNING" for t in status["tasks"]),
                      "connector": status["connector"]["state"],
                      "tasks": [t["state"] for t in status.get("tasks", [])]}
except Exception as exc:
    results["cdc"] = {"ok": False, "detail": str(exc)}
conn = psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"), dbname="ecommerce",
                        user="app_user", password=os.environ["APP_DB_PASSWORD"])
with conn, conn.cursor() as cur:
    for name, sql in {
        "silver": "SELECT coalesce(sum(rows_valid),0) FROM serving.stream_health",
        "qualite": "SELECT count(*) FROM serving.data_quality",
        "gold_temps_reel": "SELECT count(*) FROM serving.kpi_minute",
        **({"cube": "SELECT count(*) FROM serving.sales_cube",
            "catalogue": "SELECT count(*) FROM serving.data_catalog WHERE present",
            "modeles": "SELECT count(*) FROM serving.model_metrics",
            "scores": "SELECT count(*) FROM serving.abandon_risk"} if args.batch else {}),
    }.items():
        try:
            cur.execute(sql)
            count = int(cur.fetchone()[0])
            results[name] = {"ok": count > 0, "lignes": count}
        except psycopg2.Error as exc:
            conn.rollback()
            results[name] = {"ok": False, "detail": (exc.pgerror or str(exc)).strip()}
    cur.execute("SELECT query_name,active,updated_at > now()-interval '2 minutes' FROM serving.pipeline_runtime")
    runtime = cur.fetchall()
    results["flux_actifs"] = {"ok": len(runtime) == 3 and all(r[1] and r[2] for r in runtime),
                               "flux": [r[0] for r in runtime]}
    cur.execute("""SELECT count(*),bool_and(success) FROM (SELECT DISTINCT ON (layer,dataset,expectation) success
        FROM serving.data_quality WHERE layer IN ('silver','gold')
        ORDER BY layer,dataset,expectation,run_at DESC) q""")
    count, quality_ok = cur.fetchone()
    results["porte_qualite"] = {"ok": bool(quality_ok) and count >= 13, "controles": count}
    if args.batch:
        cur.execute("SELECT count(*) FROM serving.replay_runs WHERE source='commerce' AND sessions_replay<=sessions_v1 AND logic_version=2")
        replays = cur.fetchone()[0]
        results["rejeu_kappa"] = {"ok": replays > 0, "executions": replays}
conn.close()
with psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"), dbname="elan_commerce", user="commerce_app",
                      password=os.environ["APP_DB_PASSWORD"]) as commerce, commerce.cursor() as cur:
    cur.execute("SELECT count(*),coalesce(sum(montant_cents),0) FROM payments WHERE statut='REUSSI'")
    payments, cents = cur.fetchone()
    cur.execute("SELECT coalesce(sum(orders_paid),0),coalesce(sum(revenue_cents),0) FROM kpi_1min WHERE category='ALL'")
    gold_payments, gold_cents = cur.fetchone()
    results["reconciliation_boutique_gold"] = {"ok": payments == gold_payments and cents == gold_cents,
        "paiements_source": payments, "paiements_gold": int(gold_payments), "ca_centimes": int(gold_cents)}
    if args.batch:
        cur.execute("SELECT count(*) FROM rgpd_requests WHERE status='traitée'")
        processed = cur.fetchone()[0]
        results["effacement_test"] = {"ok": processed > 0, "demandes_traitees": processed}
report = {"date_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(), "checks": results}
print(json.dumps(report, ensure_ascii=False, indent=2))
raise SystemExit(0 if all(r["ok"] for r in results.values()) else 1)
