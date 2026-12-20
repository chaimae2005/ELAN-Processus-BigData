"""Vue d'ensemble Élan : chiffres Gold et navigation vers les analyses détaillées."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st

import db
import bigdata_db as bd
import registre

PERIODS = {"1 h": (60, "5 minutes"), "6 h": (360, "30 minutes"),
           "24 h": (1440, "2 hours"), "7 jours": (10080, "1 day")}


@st.cache_data(ttl=15, max_entries=32, show_spinner=False)
def load_dashboard(period):
    minutes, step = PERIODS[period]
    from vues.commercial import _kpis, _series, _par_categorie, _top_produits, _dernieres_commandes
    current, previous = _kpis(minutes), _kpis(minutes, minutes)
    series = _series(minutes, step)
    series["Période"] = series["debut"].dt.strftime("%d/%m" if minutes > 1440 else "%H:%M")
    quality = bd.table("""SELECT count(*) AS total,count(*) FILTER (WHERE success) AS ok FROM (
        SELECT DISTINCT ON (layer,dataset,expectation) success FROM serving.data_quality
        WHERE layer IN ('silver','gold') ORDER BY layer,dataset,expectation,run_at DESC) x""")
    runtime = bd.table("SELECT count(*) FILTER (WHERE active AND updated_at>now()-interval '2 minutes') AS actifs "
                       "FROM serving.pipeline_runtime")
    model = bd.table("SELECT modele,auc_roc FROM serving.model_metrics WHERE training_source='commerce' AND champion "
                     "ORDER BY entraine_le DESC LIMIT 1")
    return {"current": current,"previous": previous,"series": series,
            "categories": _par_categorie(minutes),"products": _top_produits(minutes),
            "orders": _dernieres_commandes(),"quality": quality,"runtime": runtime,"model": model,
            "alerts": db.lire_un("SELECT count(*) AS n FROM alerts WHERE status='OPEN'")["n"],
            "updated": datetime.now(ZoneInfo("Africa/Casablanca")).strftime("%H:%M:%S")}


def delta(current, previous):
    if not previous:
        return None
    value = round((float(current)-float(previous))/float(previous)*100, 1)
    return 0 if value == 0 else f"{value:+.1f} %"


def timeseries(frame, fields, *, chart_type="line", money=False):
    return {
        "tooltip": {"trigger": "axis", "valueFormatter": "%,.0f MAD" if money else "%,d"},
        "dataset": {"source": frame},
        "legend": {"show": len(fields)>1, "bottom": 0},
        "grid": {"left": 54,"right": 18,"top": 20,"bottom": 52,"containLabel": True},
        "xAxis": {"type": "category", "boundaryGap": chart_type=="bar", "axisTick": {"show": False}},
        "yAxis": {"type": "value","splitLine": {"lineStyle": {"type": "dashed","opacity": 0.4}},
                  "axisLabel": {"formatter": "compact"}},
        "series": [{"name": label,"type": chart_type,"encode": {"x": "Période","y": column},
                    "smooth": True,"showSymbol": False,"lineStyle": {"width": 3},
                    **({"areaStyle": {"opacity": 0.09}} if len(fields)==1 and chart_type=="line" else {})}
                   for column,label in fields],
    }


def render():
    with st.container(horizontal=True, vertical_alignment="center"):
        with st.container(gap=None):
            st.caption("ÉLAN / PILOTAGE COMMERCIAL")
            st.title("Vue d'ensemble", anchor=False)
            st.caption("Vos ventes, vos clients et les signaux à suivre.")
        with st.container(horizontal=True, horizontal_alignment="right", width="content"):
            st.link_button("Voir la boutique", "http://localhost:8000", icon=":material/storefront:")
    with st.container(horizontal=True, vertical_alignment="center"):
        period = st.segmented_control("Période", list(PERIODS), default="7 jours", required=True,
            key="periode", label_visibility="collapsed")
        auto = st.toggle("Actualisation auto", value=True, key="dashboard_auto")
        if st.button("Actualiser", icon=":material/refresh:", type="tertiary"):
            load_dashboard.clear()
    selected = period or "7 jours"

    @st.fragment(run_every=15 if auto else None)
    def live():
        with st.skeleton(height=150):
            data = load_dashboard(selected)
            k, old, series = data["current"], data["previous"], data["series"]
            paid, old_paid = int(k["payees"]), int(old["payees"])
            basket = float(k["ca"])/paid if paid else None
            old_basket = float(old["ca"])/old_paid if old_paid else None
            conversion = k["conversion"]
            with st.grid(4, min_column_width=215, row_height=165):
                st.metric("Chiffre d'affaires", db.mad_court(k["ca"]), delta(k["ca"],old["ca"]),
                    delta_description="vs période précédente" if old["ca"] else "Période sélectionnée",
                    help="Paiements réussis, calculés dans la couche Gold. Montants en MAD.",
                    border=True,height="stretch",chart_data=series["ca"],chart_type="area",delta_color="primary")
                st.metric("Commandes payées", paid, delta(paid,old_paid),
                    delta_description=f"sur {int(k['commandes'])} commandes créées",
                    border=True,height="stretch",chart_data=series["payees"],chart_type="bar",delta_color="primary")
                st.metric("Panier moyen", db.mad_court(basket) if basket is not None else "—",
                    delta(basket,old_basket) if basket is not None else None,
                    delta_description="par commande payée",help="CA divisé par le nombre de commandes payées.",
                    border=True,height="stretch")
                st.metric("Conversion", f"{float(conversion):.1%}" if conversion is not None else "—",
                    delta_description="paiements / sessions",help="Paiements réussis divisés par les sessions démarrées.",
                    border=True,height="stretch")

        with st.container(horizontal=True, vertical_alignment="center"):
            active = bool(data["runtime"] and data["runtime"][0]["actifs"]==3)
            st.badge("Flux actif" if active else "Flux à vérifier", icon=":material/sensors:",
                     color="green" if active else "orange")
            if data["quality"] and data["quality"][0]["total"]:
                q = data["quality"][0]
                st.badge(f"Qualité {q['ok']}/{q['total']}", icon=":material/verified:",
                         color="green" if q["ok"]==q["total"] else "orange")
            if data["model"]:
                st.badge("Modèle disponible", icon=":material/psychology:", color="gray")
            st.caption(f"Actualisé à {data['updated']} · {selected} · données de démonstration")

        if data["alerts"]:
            st.warning(f"{data['alerts']} alerte(s) commerciale(s) nécessitent votre attention.",
                       icon=":material/notification_important:")
            st.page_link(registre.PAGES["alertes"], label="Consulter les alertes", icon=":material/arrow_forward:")

        left, right = st.columns([1.8,1], gap="medium")
        with left, st.container(border=True,height="stretch"):
            st.subheader("Évolution des ventes", anchor=False)
            st.caption("Chiffre d'affaires en MAD, après paiement réussi")
            st.echarts_chart(timeseries(series,[("ca","Chiffre d'affaires")],money=True),height=300,
                key="revenue_over_time",alt="Chiffre d'affaires payé au fil de la période sélectionnée, en MAD")
        with right, st.container(border=True,height="stretch"):
            st.subheader("Répartition des ventes", anchor=False)
            st.caption("Part du chiffre d'affaires par catégorie")
            categories = data["categories"].copy()
            if categories.empty:
                st.info("Aucune vente payée sur cette période.")
            else:
                categories["ca"] = categories["ca"].astype(float)
                st.echarts_chart({
                    "dataset": {"source": categories},"tooltip": {"trigger": "item","valueFormatter": "%,.0f MAD"},
                    "legend": {"bottom": 0,"type": "scroll"},
                    "series": [{"type": "pie","radius": ["53%","75%"],"center": ["50%","44%"],
                                "encode": {"itemName": "categorie","value": "ca"},
                                "label": {"show": False},"emphasis": {"label": {"show": True,"formatter": "{b}\n{d}%"}}}],
                },height=300,key="category_sales",alt="Répartition du chiffre d'affaires entre les catégories de la boutique")

        left, right = st.columns([1.25,1], gap="medium")
        with left, st.container(border=True,height="stretch"):
            st.subheader("Paiements", anchor=False)
            attempts = int(k["payees"])+int(k["echecs"])
            failure = int(k["echecs"])/attempts if attempts else None
            st.caption(f"{int(k['echecs'])} refus sur {attempts} tentatives"
                       + (f" · taux de refus {failure:.1%}" if failure is not None else ""))
            st.echarts_chart(timeseries(series,[("payees","Acceptés"),("echecs","Refusés")],chart_type="bar"),
                height=250,key="payments_over_time",alt="Tentatives de paiement acceptées et refusées pendant la période")
        with right, st.container(border=True,height="stretch"):
            st.subheader("Produits les plus vendus", anchor=False)
            st.caption("Classement par quantité vendue")
            products = data["products"].copy()
            if products.empty:
                st.info("Les premiers produits apparaîtront après un paiement.")
            else:
                products["ca"] = products["ca"].astype(float)
                st.dataframe(products,hide_index=True,height=250,
                    column_config={"produit":"Produit","ventes":"Articles",
                        "ca":st.column_config.NumberColumn("CA (MAD)",format="%.0f MAD")},
                    alt="Les cinq produits les plus vendus avec leurs quantités et leur chiffre d'affaires")

        with st.container(border=True):
            with st.container(horizontal=True,vertical_alignment="center"):
                st.subheader("Dernières commandes",anchor=False)
                with st.container(horizontal=True,horizontal_alignment="right",width="content"):
                    st.download_button("Exporter les ventes",series.drop(columns=["debut"]).to_csv(index=False).encode("utf-8-sig"),
                        "ventes-elan.csv","text/csv",icon=":material/download:")
            orders = data["orders"].copy()
            if not orders.empty:
                orders["Montant (MAD)"] = orders["Montant (MAD)"].astype(float)
            st.dataframe(orders,hide_index=True,
                column_config={"Montant (MAD)":st.column_config.NumberColumn(format="%.2f MAD")},
                alt="Commandes récentes de la boutique, avec montant et statut de paiement")

    live()
