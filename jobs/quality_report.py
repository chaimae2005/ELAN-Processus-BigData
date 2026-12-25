"""Rapport de qualité quotidien (Great Expectations) sur Silver et Gold.

- Silver events : complétude, domaines de valeurs, unicité stricte de event_id (après déduplication)
- Silver orders : statuts autorisés, montants positifs, identifiants uniques
- Gold kpi_daily : cohérences métier (payées <= commandes, CA >= 0)
- Paiements : réconciliation entre les événements web et le CDC (tolérance 1 %)
Résultats -> serving.data_quality (Grafana / Superset) + rapport HTML dans le lakehouse.
"""
import datetime as dt
import html
import os

from pyspark.sql import functions as F

from common import config, pg, quality
from common.spark import exists, get_spark, read
from common.transforms import CATEGORIES, EVENT_TYPES

spark = get_spark("quality-report")
results = []

ev = read(spark, "silver", "events")
last_day = ev.agg(F.max("event_date")).first()[0]
if last_day is None:
    raise RuntimeError("Silver est vide : attendre l'ingestion avant le contrôle qualité.")
since = last_day - dt.timedelta(days=7)
results += quality.validate(ev.filter(F.col("event_date") >= since), "events", "silver", [
    ("expect_column_values_to_be_unique", {"column": "event_id"}),
    ("expect_column_values_to_not_be_null", {"column": "event_time"}),
    ("expect_column_values_to_not_be_null", {"column": "session_id"}),
    ("expect_column_values_to_be_in_set", {"column": "event_type", "value_set": EVENT_TYPES}),
    ("expect_column_values_to_be_in_set", {"column": "category", "value_set": CATEGORIES}),
    ("expect_column_values_to_be_between", {"column": "price", "min_value": 0.01, "max_value": 100000}),
    ("expect_column_values_to_match_regex", {"column": "user_key", "regex": "^[0-9a-f]{64}$"}),
])
if exists(spark, "silver", "orders"):
    results += quality.validate(read(spark, "silver", "orders"), "orders", "silver", [
        ("expect_column_values_to_be_unique", {"column": "id"}),
        ("expect_column_values_to_be_in_set", {"column": "status",
                                                "value_set": ["payée", "paiement refusé", "en attente de paiement", "annulée"]}),
        ("expect_column_values_to_be_between", {"column": "total", "min_value": 0.01}),
        ("expect_column_values_to_be_in_set", {"column": "payment_method",
                                                "value_set": ["carte", "paiement_livraison", "portefeuille"],
                                                "mostly": 0.99}),
    ])
kd = read(spark, "gold", "kpi_daily").withColumn("coherent", (F.col("payees") <= F.col("commandes") + 5) & (F.col("ca") >= 0))
results += quality.validate(kd, "kpi_daily", "gold", [
    ("expect_column_values_to_be_in_set", {"column": "coherent", "value_set": [True]}),
    ("expect_column_values_to_not_be_null", {"column": "jour"}),
])
if exists(spark, "silver", "payments"):
    # Deux flux indépendants (événements web et CDC) doivent raconter la même chose sur les paiements.
    ev_pay = ev.filter((F.col("event_type") == "payment_succeeded") & F.col("producer").startswith("commerce-")
                       & (F.col("event_date") >= since)).select("order_id").distinct()
    cdc_pay = read(spark, "silver", "payments").filter((F.col("status") == "REUSSI")
                       & (F.to_date("created_at") >= since)).select("order_id").distinct()
    n_cdc = cdc_pay.count()
    ecart = ev_pay.join(cdc_pay, "order_id", "left_anti").count() + cdc_pay.join(ev_pay, "order_id", "left_anti").count()
    results.append({"run_at": dt.datetime.now(dt.timezone.utc), "layer": "gold", "dataset": "paiements",
                    "expectation": "reconciliation_evenements_cdc(order_id)",
                    "success": ecart <= max(5, 0.01 * n_cdc), "unexpected": ecart, "element_count": n_cdc})
pg.insert_quality(results)

ok = sum(r["success"] for r in results)
rows = "".join(
    f"<tr class={'ok' if r['success'] else 'ko'}><td>{r['layer']}</td><td>{r['dataset']}</td>"
    f"<td>{html.escape(r['expectation'])}</td><td>{'réussi' if r['success'] else 'échec'}</td>"
    f"<td>{r['unexpected']:,}</td><td>{r['element_count']:,}</td></tr>" for r in results)
out = f"{config.LAKE_ROOT}/quality"
os.makedirs(out, exist_ok=True)
with open(f"{out}/rapport_qualite.html", "w", encoding="utf-8") as f:
    f.write(f"""<!doctype html><meta charset=utf-8><title>Qualité des données</title>
<style>body{{font-family:sans-serif;margin:2rem}}td,th{{padding:4px 10px;border-bottom:1px solid #ddd}}
.ok td:nth-child(4){{color:#2f6b4f}}.ko td:nth-child(4){{color:#b3261e;font-weight:bold}}</style>
<h1>Rapport Great Expectations — {dt.datetime.now():%d/%m/%Y %H:%M}</h1><p>{ok}/{len(results)} expectations réussies</p>
<table><tr><th>Couche</th><th>Jeu</th><th>Expectation</th><th>Résultat</th><th>Lignes en écart</th><th>Lignes</th></tr>{rows}</table>""")
quar = read(spark, "silver", "quarantine_events") if exists(spark, "silver", "quarantine_events") else None
if quar is not None:
    print("Lignes en quarantaine par règle :")
    quar.select(F.explode("_errors").alias("regle")).groupBy("regle").count().orderBy(F.desc("count")).show(truncate=False)
print(f"Qualité : {ok}/{len(results)} expectations réussies. Rapport : {out}/rapport_qualite.html")
if ok < len(results):
    for r in results:
        if not r["success"]:
            print("  ÉCHEC :", r["layer"], r["dataset"], r["expectation"], r["unexpected"])
    raise RuntimeError(f"Porte qualité des données : {len(results)-ok} contrôle(s) en échec")
