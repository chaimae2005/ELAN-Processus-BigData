"""Vue d'ensemble : l'argent encaissé d'abord, puis ce qui l'explique, puis l'état de la plateforme."""
from datetime import datetime
from zoneinfo import ZoneInfo

import streamlit as st

import bigdata_db as bd
import db
import registre
import ui

PERIODES = {"1 h": (60, "5 minutes", "%H:%M"), "6 h": (360, "30 minutes", "%H:%M"),
            "24 h": (1440, "2 hours", "%H:%M"), "7 jours": (10080, "1 day", "%d/%m"),
            "30 jours": (43200, "1 day", "%d/%m")}
VOLUME_MINIMAL = 10  # en dessous, comparer deux périodes donnerait des pourcentages sans signification
STATUTS = {"Payée": "green", "En attente": "orange", "Annulée": "gray"}


@st.cache_data(ttl=15, max_entries=32, show_spinner=False)
def charger(periode):
    from vues.commercial import _dernieres_commandes, _kpis, _par_categorie, _series, _top_produits
    minutes, pas, format_heure = PERIODES[periode]
    series = _series(minutes, pas)
    series["Période"] = series["debut"].dt.strftime(format_heure)
    if pas == "1 day" and len(series):
        series.loc[series.index[-1], "Période"] = "aujourd'hui"  # journée en cours, donc incomplète
    qualite = bd.table("""SELECT count(*) AS total,count(*) FILTER (WHERE success) AS ok FROM (
        SELECT DISTINCT ON (layer,dataset,expectation) success FROM serving.data_quality
        WHERE layer IN ('silver','gold') ORDER BY layer,dataset,expectation,run_at DESC) x""")
    flux = bd.table("SELECT count(*) FILTER (WHERE active AND updated_at>now()-interval '2 minutes') AS actifs "
                    "FROM serving.pipeline_runtime")
    modele = bd.table("SELECT auc_roc FROM serving.model_metrics WHERE training_source='commerce' AND champion "
                      "ORDER BY entraine_le DESC LIMIT 1")
    return {"actuel": _kpis(minutes), "avant": _kpis(minutes, minutes), "series": series,
            "categories": _par_categorie(minutes), "produits": _top_produits(minutes),
            "commandes": _dernieres_commandes(), "qualite": qualite, "flux": flux, "modele": modele,
            "alertes": db.lire_un("SELECT count(*) AS n FROM alerts WHERE status='OPEN'")["n"],
            "heure": datetime.now(ZoneInfo("Africa/Casablanca")).strftime("%H:%M:%S")}


def evolution(actuel, avant, comparable):
    if not comparable or actuel is None or not avant:
        return None
    return f"{(float(actuel) / float(avant) - 1) * 100:+.1f} %".replace(".", ",")


def render():
    droite = ui.entete("Vue d'ensemble", "Ce que la boutique encaisse, et ce qui l'explique.")
    with droite:
        periode = st.segmented_control("Période", list(PERIODES), default="7 jours", required=True, key="periode",
                                       label_visibility="collapsed") or "7 jours"
        with st.popover("", icon=":material/more_horiz:", help="Options"):
            auto = st.toggle("Actualiser toutes les 15 s", value=True, key="dashboard_auto")
            if st.button("Actualiser maintenant", icon=":material/refresh:", type="tertiary"):
                charger.clear()
            st.download_button("Exporter les ventes (CSV)",
                               lambda: charger(periode)["series"].drop(columns=["debut"]).to_csv(index=False).encode("utf-8-sig"),
                               "ventes-elan.csv", "text/csv", icon=":material/download:", type="tertiary")
            st.link_button("Ouvrir la boutique", "http://localhost:8000", icon=":material/storefront:", type="tertiary")

    @st.fragment(run_every=15 if auto else None)
    def contenu():
        d = charger(periode)
        k, avant, series = d["actuel"], d["avant"], d["series"]
        payees, payees_avant, echecs = int(k["payees"]), int(avant["payees"]), int(k["echecs"])
        comparable = payees_avant >= VOLUME_MINIMAL
        panier = float(k["ca"]) / payees if payees else None
        panier_avant = float(avant["ca"]) / payees_avant if payees_avant else None

        if d["alertes"]:
            with st.container(key="bandeau_alerte", horizontal=True, vertical_alignment="center",
                              horizontal_alignment="distribute"):
                pluriel = "s" if d["alertes"] > 1 else ""
                st.markdown(f":material/notifications_active: **{d['alertes']} alerte{pluriel} commerciale{pluriel}** "
                            "à traiter", width="content")
                st.page_link(registre.PAGES["alertes"], label="Voir les alertes")

        gauche, droite = st.columns([2.1, 1], gap="small")
        with gauche, ui.carte("ca", height="stretch"):
            st.metric("Chiffre d'affaires encaissé", db.mad_court(k["ca"]), evolution(k["ca"], avant["ca"], comparable),
                      delta_description="par rapport à la période précédente" if comparable else None,
                      help="Paiements réussis, calculés par Spark dans la couche Gold.")
            st.echarts_chart(ui.courbe(series, "Période", "ca", "Chiffre d'affaires"), height=250, key="ca_temps",
                             alt="Chiffre d'affaires encaissé au fil de la période, en MAD")
        with droite, st.container(gap="small", height="stretch"):
            st.metric("Commandes payées", ui.nombre(payees), evolution(payees, payees_avant, comparable), border=True,
                      height="stretch", help=f"Sur {ui.nombre(k['commandes'])} commandes créées pendant la période.")
            st.metric("Panier moyen", db.mad_court(panier) if panier else "—",
                      evolution(panier, panier_avant, comparable), border=True, height="stretch",
                      help="Chiffre d'affaires divisé par le nombre de commandes payées.")
            points = ((float(k["conversion"]) - float(avant["conversion"])) * 100
                      if comparable and k["conversion"] is not None and avant["conversion"] else None)
            st.metric("Taux de conversion", ui.pourcent(k["conversion"]),
                      f"{points:+.1f} pt".replace(".", ",") if points is not None else None, border=True,
                      height="stretch", help="Part des visites qui aboutissent à un achat : paiements réussis divisés par les sessions démarrées.")

        gauche, droite = st.columns(2, gap="small")
        with gauche, ui.carte("categories", "Ventes par catégorie", "Montant des articles payés, en MAD", height="stretch"):
            cat = d["categories"]
            if cat.empty:
                st.info("Aucune vente payée sur cette période.")
            else:
                montants = cat["ca"].astype(float)
                part = montants / montants.sum()
                st.echarts_chart(ui.barres(cat["categorie"], montants,
                                           [f"{ui.court(m)}  ({ui.pourcent(p, 0)})" for m, p in zip(montants, part)])
                                 | {"grid": {"left": 4, "right": 100, "top": 4, "bottom": 4, "containLabel": True}},
                                 height=230, key="ca_categorie", alt="Chiffre d'affaires par catégorie, du plus grand au plus petit")
        with droite, ui.carte("produits", "Produits les plus vendus", "Classés par quantité", height="stretch"):
            top = d["produits"]
            if top.empty:
                st.info("Les produits apparaîtront après un premier paiement.")
            else:
                top = top.assign(ca=top["ca"].astype(float).round(), ventes=top["ventes"].astype(int))
                st.dataframe(top, hide_index=True, column_config={
                    "produit": st.column_config.TextColumn("Produit", width="medium"),
                    "ventes": st.column_config.ProgressColumn("Quantité", format="%d", min_value=0,
                                                              max_value=int(top["ventes"].max()), color=ui.MAJORELLE),
                    "ca": ui.mad("Ventes")},
                    alt="Les cinq produits les plus vendus")

        gauche, droite = st.columns(2, gap="small")
        tentatives = payees + echecs
        with gauche, ui.carte("paiements", "Paiements", "Aucune tentative sur la période" if not tentatives else
                              f"{ui.nombre(echecs)} refus sur {ui.nombre(tentatives)} tentatives, "
                              f"soit {ui.pourcent(echecs / tentatives)}", height="stretch"):
            st.echarts_chart(ui.colonnes_empilees(series, "Période", [("payees", "Acceptés", ui.MAJORELLE),
                                                                      ("echecs", "Refusés", ui.SAFRAN)]),
                             height=260, key="paiements_temps", alt="Paiements acceptés et refusés au fil de la période")
        with droite, ui.carte("commandes", "Dernières commandes", "Les plus récentes, toutes périodes confondues",
                              height="stretch"):
            cmd = d["commandes"]
            if cmd.empty:
                st.info("Aucune commande pour le moment.")
            else:
                cmd = cmd.assign(**{"Montant": cmd["Montant"].astype(float).round(), "Statut": cmd["Statut"].map(lambda s: [s])})
                st.dataframe(cmd, hide_index=True, height=265, column_config={
                    "N°": st.column_config.NumberColumn(format="%d", width=58),
                    "Heure": st.column_config.TextColumn(width=58),
                    "Montant": ui.mad("Montant"),
                    "Client": st.column_config.TextColumn(width=150),
                    "Statut": st.column_config.MultiselectColumn(options=list(STATUTS), color=list(STATUTS.values()))},
                    alt="Huit dernières commandes avec montant et statut")

        with st.container(horizontal=True, vertical_alignment="center"):
            actif = bool(d["flux"] and d["flux"][0]["actifs"] == 3)
            st.badge("Flux temps réel actif" if actif else "Flux temps réel à vérifier", icon=":material/sensors:",
                     color="green" if actif else "orange")
            if d["qualite"] and d["qualite"][0]["total"]:
                q = d["qualite"][0]
                st.badge(f"Qualité {q['ok']}/{q['total']}", icon=":material/verified:",
                         color="green" if q["ok"] == q["total"] else "orange")
            if d["modele"]:
                st.badge(f"Modèle en service, AUC {d['modele'][0]['auc_roc']:.2f}".replace(".", ","),
                         icon=":material/network_intelligence:", color="gray")
            st.caption(f"Actualisé à {d['heure']}. Données de démonstration.", width="content")

    contenu()
