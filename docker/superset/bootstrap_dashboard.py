"""Crée automatiquement dans Superset : les connexions (couche de service PostgreSQL + Spark SQL Thrift),
les jeux de données Gold, les graphiques et le dashboard métier « ELAN — Pilotage commercial ».
Idempotent : relançable sans créer de doublons.  python /app/bootstrap_dashboard.py
"""
import json
import os
import time

import requests
from urllib.parse import quote_plus

BASE = "http://localhost:8088"
s = requests.Session()


def wait():
    for _ in range(60):
        try:
            if s.get(f"{BASE}/health", timeout=5).ok:
                return
        except requests.RequestException:
            pass
        time.sleep(5)
    raise SystemExit("Superset ne répond pas")


def login():
    r = s.post(f"{BASE}/api/v1/security/login", json={"username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                                                      "provider": "db", "refresh": True})
    r.raise_for_status()
    s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
    csrf = s.get(f"{BASE}/api/v1/security/csrf_token/").json()["result"]
    s.headers.update({"X-CSRFToken": csrf, "Referer": BASE})


def find(kind, col, value):
    q = json.dumps({"filters": [{"col": col, "opr": "eq", "value": value}]})
    res = s.get(f"{BASE}/api/v1/{kind}/", params={"q": q}).json().get("result", [])
    return res[0]["id"] if res else None


def database(name, uri):
    found = find("database", "database_name", name)
    if found:
        return found
    r = s.post(f"{BASE}/api/v1/database/", json={"database_name": name, "sqlalchemy_uri": uri,
                                                 "expose_in_sqllab": True, "allow_run_async": False})
    r.raise_for_status()
    return r.json()["id"]


def dataset(db_id, table, schema="serving"):
    q = json.dumps({"filters": [{"col": "table_name", "opr": "eq", "value": table}]})
    res = s.get(f"{BASE}/api/v1/dataset/", params={"q": q}).json().get("result", [])
    if res:
        refresh = s.put(f"{BASE}/api/v1/dataset/{res[0]['id']}/refresh")
        refresh.raise_for_status()
        return res[0]["id"]
    r = s.post(f"{BASE}/api/v1/dataset/", json={"database": db_id, "schema": schema, "table_name": table})
    r.raise_for_status()
    return r.json()["id"]


M = lambda sql, label: {"expressionType": "SQL", "sqlExpression": sql, "label": label}  # noqa: E731
F = lambda sql: {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}  # noqa: E731


def chart(name, viz, ds_id, params, dash_id):
    params = {"viz_type": viz, "datasource": f"{ds_id}__table", "row_limit": 10000, **params}
    payload = {"slice_name": name, "viz_type": viz, "datasource_id": ds_id, "datasource_type": "table",
               "params": json.dumps(params), "dashboards": [dash_id]}
    found = find("chart", "slice_name", name)
    r = s.put(f"{BASE}/api/v1/chart/{found}", json=payload) if found else s.post(f"{BASE}/api/v1/chart/", json=payload)
    r.raise_for_status()
    return found or r.json()["id"]


def main():
    wait()
    login()
    pg = database("Lakehouse — couche de service (PostgreSQL)",
                  f"postgresql+psycopg2://bi_reader:{quote_plus(os.environ['BI_DB_PASSWORD'])}@postgres:5432/ecommerce")
    try:
        if os.environ.get("ENABLE_SPARK_THRIFT", "true").lower() != "true":
            raise RuntimeError("Thrift désactivé dans le mode démo, cube publié via PostgreSQL")
        database("Lakehouse Delta — Spark SQL (Thrift)", "hive://spark-thrift:10000/gold")
    except (requests.HTTPError, RuntimeError) as exc:  # le Thrift Server peut démarrer après Superset
        print("Connexion Spark Thrift non créée (relancer plus tard) :", exc)

    ds = {t: dataset(pg, t) for t in ["kpi_daily", "funnel_daily", "sales_cube", "abandon_risk",
                                     "customer_segments", "model_metrics", "data_catalog", "v_funnel_etapes"]}

    title = "ELAN — Pilotage commercial"
    dash = find("dashboard", "dashboard_title", title)
    if not dash:
        r = s.post(f"{BASE}/api/v1/dashboard/", json={"dashboard_title": title, "published": True,
                                                      "slug": "elan"})
        r.raise_for_status()
        dash = r.json()["id"]

    toutes = [F("category = 'Toutes'")]
    niveau_tout = "niveau_agregation=19"
    charts = [
        [chart("CA total (période)", "big_number_total", ds["kpi_daily"],
               {"metric": M("SUM(ca)", "CA (MAD)"), "adhoc_filters": toutes, "y_axis_format": ".3s",
                "subheader": "MAD"}, dash),
         chart("Commandes payées", "big_number_total", ds["kpi_daily"],
               {"metric": M("SUM(payees)", "Commandes payées"), "adhoc_filters": toutes, "y_axis_format": ",d"}, dash),
         chart("Taux de conversion", "big_number_total", ds["kpi_daily"],
               {"metric": M("100.0*SUM(payees)/NULLIF(SUM(sessions),0)", "Conversion (%)"),
                "adhoc_filters": toutes, "y_axis_format": ".2f", "subheader": "%"}, dash),
         chart("Taux d'échec de paiement", "big_number_total", ds["kpi_daily"],
               {"metric": M("100.0*SUM(echecs)/NULLIF(SUM(payees)+SUM(echecs),0)", "Échec (%)"),
                "adhoc_filters": toutes, "y_axis_format": ".2f", "subheader": "%"}, dash)],
        [chart("CA journalier par catégorie", "echarts_timeseries_bar", ds["kpi_daily"],
               {"x_axis": "jour", "time_grain_sqla": "P1D", "metrics": [M("SUM(ca)", "CA")], "groupby": ["category"],
                "adhoc_filters": [F("category <> 'Toutes'")], "stack": "Stack", "show_legend": True}, dash),
         chart("Conversion et panier moyen", "echarts_timeseries_line", ds["kpi_daily"],
               {"x_axis": "jour", "time_grain_sqla": "P1D", "adhoc_filters": toutes,
                "metrics": [M("100.0*SUM(payees)/NULLIF(SUM(sessions),0)", "Conversion (%)"),
                            M("SUM(ca)/NULLIF(SUM(payees),0)/100", "Panier moyen (centaines MAD)")]}, dash)],
        [chart("Entonnoir de conversion", "funnel", ds["v_funnel_etapes"],
               {"groupby": ["etape"], "metric": M("SUM(valeur)", "Sessions"), "sort_by_metric": True,
                "show_labels": True, "label_type": "key_value_percent"}, dash),
         chart("Conversion par canal et appareil", "pivot_table_v2", ds["funnel_daily"],
               {"groupbyRows": ["traffic_source"], "groupbyColumns": ["device"],
                "metrics": [M("ROUND(100.0*SUM(paiements)/NULLIF(SUM(sessions),0),2)", "Conversion %")],
                "aggregateFunction": "Sum"}, dash)],
        [chart("Cube : CA par catégorie et moyen de paiement", "pivot_table_v2", ds["sales_cube"],
               {"groupbyRows": ["categorie"], "groupbyColumns": ["moyen_paiement"],
                "metrics": [M("SUM(chiffre_affaires)", "CA")], "adhoc_filters": [F(niveau_tout)],
                "aggregateFunction": "Sum", "rowTotals": False, "colTotals": False}, dash),
         chart("Cube : CA par ville", "echarts_timeseries_bar", ds["sales_cube"],
               {"x_axis": "ville", "metrics": [M("SUM(chiffre_affaires)", "CA")],
                "adhoc_filters": [F("mois='Tous' AND categorie='Toutes' AND moyen_paiement='Tous' AND appareil='Tous' "
                                    "AND ville<>'Toutes'")], "orientation": "horizontal"}, dash)],
        [chart("Paniers à risque d'abandon (modèle MLlib)", "pie", ds["abandon_risk"],
               {"groupby": ["niveau_risque"], "metric": M("SUM(valeur_panier)", "Valeur des paniers"),
                "adhoc_filters": [F("a_achete_reel = 0")],
                "show_labels": True, "label_type": "key_percent"}, dash),
         chart("Segments clients (RFM)", "table", ds["customer_segments"],
               {"query_mode": "raw", "all_columns": ["segment", "clients", "montant_moyen", "commandes_moyennes"]}, dash),
         chart("Performance des modèles (MLflow)", "table", ds["model_metrics"],
               {"query_mode": "raw", "all_columns": ["modele", "auc_roc", "auc_pr", "f1", "rappel_achat", "champion",
                                                     "entraine_le"], "adhoc_filters": [F("training_source='commerce'")], "show_cell_bars": False,
                "column_config": {c: {"d3NumberFormat": ".3f"} for c in ["auc_roc", "auc_pr", "f1", "rappel_achat"]},
                "order_by_cols": ['["entraine_le", false]']}, dash)],
    ]

    pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    for i, row in enumerate(charts):
        rid = f"ROW-{i}"
        pos["GRID_ID"]["children"].append(rid)
        pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for cid in row:
            key = f"CHART-{cid}"
            pos[rid]["children"].append(key)
            pos[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                        "meta": {"chartId": cid, "width": 12 // len(row), "height": 30 if i == 0 else 55}}
    r = s.put(f"{BASE}/api/v1/dashboard/{dash}", json={"position_json": json.dumps(pos),
                                                        "json_metadata": json.dumps({"refresh_frequency": 300})})
    r.raise_for_status()
    print(f"Dashboard prêt : {BASE}/superset/dashboard/elan/")


if __name__ == "__main__":
    for attempt in range(120):
        try:
            main()
            break
        except Exception as exc:  # noqa: BLE001
            print("Bootstrap Superset, nouvel essai :", exc)
            if attempt == 119:
                raise
            time.sleep(15)
