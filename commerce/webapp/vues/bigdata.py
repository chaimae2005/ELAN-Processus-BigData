"""Analyse (cube, prédiction) et données (plateforme, qualité, protection)."""
import re

import pandas as pd
import streamlit as st

import bigdata_db as bd
import db
import ui

DATE = st.column_config.DatetimeColumn


def autoriser(admin=False):
    roles = ("ADMIN",) if admin else ("ADMIN", "COMMERCIAL")
    if st.session_state.get("user", {}).get("role") not in roles:
        st.error("Accès réservé à l'équipe.")
        st.stop()


# --------------------------------------------------------------------------- Plateforme
SCHEMA = '''digraph {
  rankdir=LR; bgcolor="transparent"; nodesep=0.28; ranksep=0.42;
  node [shape=box, style="rounded,filled", fontname="Arial", fontsize=12, color="#DDDFEC", fillcolor="#FFFFFF",
        fontcolor="#1B1D2E", margin="0.16,0.09"];
  edge [color="#9A9DB8", arrowsize=0.6];
  B [label="Boutique"]; P [label="PostgreSQL"]; D [label="Debezium"]; K [label="Kafka"];
  node [fillcolor="#4B3FD1", color="#4B3FD1", fontcolor="#FFFFFF"];
  Br [label="Bronze"]; S [label="Silver"]; G [label="Gold"];
  node [fillcolor="#FFFFFF", color="#DDDFEC", fontcolor="#1B1D2E"];
  Q [label="Great Expectations"]; C [label="Cube Spark SQL"]; M [label="MLlib et MLflow"];
  T [label="Tableaux de bord"]; A [label="Airflow"];
  B -> P -> D -> K; B -> K [label="clics", fontname="Arial", fontsize=10, fontcolor="#5C6078"];
  K -> Br -> S -> G; Q -> S [style=dashed]; G -> C; G -> M; G -> T; A -> G [style=dashed];
}'''
TRAITEMENTS = [
    ("elan_chaine_complete", "Chaîne complète", "Cube, qualité, modèles, catalogue et protection des données.",
     "Lancer la chaîne"),
    ("elan_rejeu_kappa", "Rejeu Kappa", "Relit le journal Kafka avec et sans les robots, puis compare.",
     "Lancer le rejeu"),
]
ETATS = {"running": ("En cours", "blue"), "queued": ("En attente", "orange"),
         "success": ("Réussi", "green"), "failed": ("Échec", "red")}


def _traitement(dag, titre, aide, bouton):
    with ui.carte(dag, titre, aide, height="stretch"):
        try:
            runs = bd.airflow(dag).get("dag_runs", [])
        except Exception:
            st.warning("Airflow ne répond pas encore. Il lui faut quelques minutes après le démarrage.")
            return
        actifs = [r for r in runs if r["state"] in ("queued", "running")]
        courant = next((r for r in actifs if r["state"] == "running"), runs[0] if runs else None)
        if not courant:
            st.caption("Jamais lancé.")
        else:
            texte, couleur = ETATS.get(courant["state"], (courant["state"], "gray"))
            st.badge(texte, color=couleur)
            if courant["state"] == "running":
                # « bilan_chaine » ne s'exécute qu'en cas d'échec : il ne compte pas dans l'avancement.
                taches = [t for t in bd.airflow_tasks(dag, courant["dag_run_id"])
                          if t["state"] != "removed" and t["task_id"] != "bilan_chaine"]
                faites = sum(t["state"] in ("success", "skipped") for t in taches)
                en_cours = [t["task_id"].split(".")[-1].replace("_", " ") for t in taches if t["state"] == "running"]
                if taches:
                    st.progress(faites / len(taches), text=f"{faites} étapes sur {len(taches)}"
                                + (f", en cours : {', '.join(en_cours)}" if en_cours else ""))
            if courant["state"] == "failed":
                st.error("Le dernier traitement a échoué. Ouvrez Airflow pour voir l'étape en rouge.")
        if st.session_state.user["role"] == "ADMIN" and st.button(
                bouton, key="trigger_" + dag, disabled=bool(actifs), icon=":material/play_arrow:"):
            resultat = bd.airflow(dag, trigger=True)
            st.toast("Un traitement est déjà en cours." if resultat.get("already_active") else "Traitement lancé.")
            st.rerun(scope="fragment")


def plateforme():
    autoriser()
    ui.entete("Plateforme Big Data", "Architecture Kappa : un seul chemin, du clic au tableau de bord.")
    with ui.carte("schema"):
        st.graphviz_chart(SCHEMA, width="stretch")

    @st.fragment(run_every=15)
    def etat():
        sante = bd.table("SELECT rows_in,rows_valid,rows_invalid,updated_at FROM serving.stream_health "
                         "WHERE query_name='silver_events'")
        flux = {r["query_name"]: r for r in bd.table(
            "SELECT query_name,active AND updated_at > now()-interval '2 minutes' AS actif,last_batch_id "
            "FROM serving.pipeline_runtime")}
        with st.grid(4, min_column_width=150):
            for nom in ("bronze", "silver", "gold"):
                f = flux.get(nom)
                st.metric(f"Flux {nom.capitalize()}", "Actif" if f and f["actif"] else "À vérifier",
                          f"lot {f['last_batch_id']}" if f else "aucun lot", border=True, delta_arrow="off",
                          delta_color="off")
            if sante:
                s = sante[0]
                st.metric("Dernier lot contrôlé", f"{ui.nombre(s['rows_in'])} ligne{'s' if s['rows_in'] > 1 else ''}",
                          f"{ui.nombre(s['rows_invalid'])} en quarantaine", border=True, delta_arrow="off",
                          delta_color="off")
        for colonne, traitement in zip(st.columns(2, gap="small"), TRAITEMENTS):
            with colonne:
                _traitement(*traitement)
    etat()

    with ui.carte("rejeu", "Effet du changement de logique", "La logique 2 retire les robots. Les ventes ne doivent pas changer."):
        rejeux = bd.table("SELECT run_at,sessions_v1,sessions_replay,vues_v1,vues_replay,ca "
                          "FROM serving.replay_runs ORDER BY run_at DESC LIMIT 5")
        if rejeux:
            r = pd.DataFrame(rejeux)
            r["ca"] = r["ca"].astype(float).round()
            r.insert(3, "robots", r["sessions_v1"] - r["sessions_replay"])
            st.dataframe(r, hide_index=True, column_config={
                "run_at": DATE("Exécuté le", format="DD/MM/YYYY HH:mm"), "sessions_v1": "Sessions, logique 1",
                "sessions_replay": "Sessions, logique 2", "robots": "Robots retirés", "vues_v1": "Vues, logique 1",
                "vues_replay": "Vues, logique 2", "ca": ui.mad("Ventes")})
        else:
            st.info("Lancez le rejeu Kappa ci-dessus pour comparer les deux logiques.")
    with st.container(horizontal=True, vertical_alignment="center"):
        st.caption("Outils", width="content")
        for nom, lien in [("Airflow", "http://localhost:8080"), ("MLflow", "http://localhost:5000"),
                          ("Superset", "http://localhost:8088/superset/dashboard/elan/"),
                          ("Grafana", "http://localhost:3000/d/elan-temps-reel")]:
            st.link_button(nom, lien, icon=":material/open_in_new:", type="tertiary")
    st.caption("Sur cette machine, Spark tourne en local pour économiser la mémoire. Le mode Complet utilise un master et deux workers.")


# --------------------------------------------------------------------------- Cube
# dimension : (libellé, valeur du sous-total, bit dans grouping_id quand la dimension est agrégée)
AXES = {"mois": ("Mois", "Tous", 16), "categorie": ("Catégorie", "Toutes", 8),
        "moyen_paiement": ("Moyen de paiement", "Tous", 4), "appareil": ("Appareil", "Tous", 2),
        "ville": ("Ville", "Toutes", 1)}
MESURES = {"chiffre_affaires": "Chiffre d'affaires", "commandes_payees": "Commandes payées",
           "panier_moyen": "Panier moyen", "commandes_refusees": "Commandes refusées"}
LIBELLES = {"paiement_livraison": "À la livraison", "carte": "Carte", "portefeuille": "Portefeuille",
            "mobile": "Mobile", "desktop": "Ordinateur", "tablet": "Tablette", "inconnu": "Inconnu",
            "inconnue": "Inconnue"}


def niveau(dimensions) -> int:
    """grouping_id Spark du niveau qui détaille exactement ces dimensions."""
    return sum(bit for axe, (_, _, bit) in AXES.items() if axe not in dimensions)


def _lire_cube(dimensions, filtres):
    conditions = "".join(f" AND {axe}=%s" for axe in filtres)  # les noms viennent d'AXES, jamais de l'utilisateur
    return pd.DataFrame(bd.table(
        f"SELECT {', '.join(AXES)}, {', '.join(MESURES)} FROM serving.sales_cube WHERE niveau_agregation=%s{conditions}",
        (niveau({*dimensions, *filtres}), *filtres.values())))


def _formater(mesure, v):
    return db.mad_court(float(v or 0) * 100) if mesure in ("chiffre_affaires", "panier_moyen") else ui.nombre(v)


def cube():
    autoriser()
    ui.entete("Cube des ventes", "Croisez les ventes selon cinq axes, calculés à l'avance par Spark SQL.")
    if not bd.table("SELECT 1 FROM serving.sales_cube LIMIT 1"):
        st.info("Le cube sera disponible après la chaîne Airflow. Lancez-la depuis « Plateforme Big Data ».")
        return
    with st.container(horizontal=True, vertical_alignment="bottom"):
        mesure = st.selectbox("Mesure", list(MESURES), format_func=MESURES.get, width=210)
        axe = st.selectbox("Détailler par", list(AXES), index=1, format_func=lambda a: AXES[a][0], width=190)
        second = st.selectbox("Croiser avec", [None, *[a for a in AXES if a != axe]], width=190,
                              format_func=lambda a: AXES[a][0] if a else "Aucun autre axe")
        restants = [a for a in AXES if a not in (axe, second)]
        with st.popover("Filtrer", icon=":material/filter_alt:"):
            filtres = {}
            for a in restants:
                valeurs = [r["v"] for r in bd.table(
                    f"SELECT DISTINCT {a} AS v FROM serving.sales_cube WHERE niveau_agregation=%s ORDER BY 1", (niveau({a}),))]
                v = st.selectbox(AXES[a][0], [None, *valeurs], key=f"filtre_{a}",
                                 format_func=lambda x: "Tout" if x is None else LIBELLES.get(x, x))
                if v:
                    filtres[a] = v
    dims = [axe] + ([second] if second else [])
    donnees, total = _lire_cube(dims, filtres), _lire_cube([], filtres)
    if donnees.empty or total.empty:
        st.info("Aucune vente pour cette sélection. Retirez un filtre.")
        return
    for m in MESURES:
        donnees[m] = donnees[m].fillna(0).astype(float)
    with st.grid(4, min_column_width=150):
        for m, nom in MESURES.items():
            unite = " (MAD)" if m in ("chiffre_affaires", "panier_moyen") else ""
            st.metric(nom + unite, ui.nombre(total.iloc[0][m]), border=True)
    if filtres:
        st.caption("Filtre actif : " + ", ".join(f"{AXES[a][0].lower()} = {LIBELLES.get(v, v)}" for a, v in filtres.items()))
    donnees = donnees.sort_values(axe if axe == "mois" else mesure, ascending=axe == "mois")
    for d in dims:
        donnees[d] = donnees[d].map(lambda v: LIBELLES.get(v, v))
    titre = f"{MESURES[mesure]} par {AXES[axe][0].lower()}" + (f" et {AXES[second][0].lower()}" if second else "")
    with ui.carte("cube", titre, "En MAD" if mesure in ("chiffre_affaires", "panier_moyen") else "En nombre de commandes"):
        if second:
            table = donnees.pivot(index=axe, columns=second, values=mesure).fillna(0)
            ordre = table.sum(axis=1).sort_values(ascending=False).index if axe != "mois" else table.index
            table = table.loc[ordre, table.sum().sort_values(ascending=False).index if second != "mois" else table.columns]
            maxi = float(table.to_numpy().max()) or 1.0
            st.echarts_chart({
                "tooltip": {"trigger": "item"},
                "grid": {"left": 4, "right": 4, "top": 4, "bottom": 4, "containLabel": True},
                "xAxis": {"type": "category", "position": "top", "data": list(table.columns), **ui.AXE,
                          "axisLabel": {"color": ui.DOUX, "interval": 0, "hideOverlap": True}},
                "yAxis": {"type": "category", "inverse": True, "data": list(table.index), **ui.AXE},
                "visualMap": {"show": False, "min": 0, "max": maxi, "inRange": {"color": ["#F1F0FC", "#A9A2EE", ui.MAJORELLE]}},
                "series": [{"type": "heatmap", "itemStyle": {"borderColor": "#FFFFFF", "borderWidth": 2},
                            "data": [{"value": [x, y, float(v)], "name": f"{l}, {c}",
                                      "label": {"show": True, "formatter": ui.nombre(v),
                                                "color": "#FFFFFF" if v > maxi * 0.6 else ui.ENCRE}}
                                     for y, (l, ligne) in enumerate(table.iterrows())
                                     for x, (c, v) in enumerate(ligne.items())]}],
            }, height=60 + 44 * len(table), key="cube_croise", alt=titre)
        else:
            st.echarts_chart(ui.barres(donnees[axe], donnees[mesure], [_formater(mesure, v) for v in donnees[mesure]]),
                             height=max(90, 34 * len(donnees)), key="cube_barres", alt=titre)
    affichage = donnees[[*dims, *MESURES]]
    st.dataframe(affichage.round(0), hide_index=True, column_config={
        **{d: AXES[d][0] for d in dims},
        "chiffre_affaires": ui.mad(MESURES["chiffre_affaires"]),
        "panier_moyen": ui.mad(MESURES["panier_moyen"]),
        "commandes_payees": st.column_config.NumberColumn(MESURES["commandes_payees"], format="%d"),
        "commandes_refusees": st.column_config.NumberColumn(MESURES["commandes_refusees"], format="%d")})
    st.download_button("Exporter en CSV", affichage.to_csv(index=False).encode("utf-8-sig"), "cube-elan.csv", "text/csv",
                       icon=":material/download:", type="tertiary")


# --------------------------------------------------------------------------- Modèles
MODELES = {"regression_logistique": "Régression logistique", "foret_aleatoire": "Forêt aléatoire",
           "gradient_boosting": "Gradient boosting"}
SEUIL_AUC = 0.65


def modeles():
    autoriser()
    ui.entete("Prédiction d'abandon", "Un panier ira-t-il jusqu'au paiement ? Réponse de Spark MLlib, avant le passage en caisse.")
    lignes = bd.table("SELECT modele,auc_roc,auc_pr,f1,champion,entraine_le FROM serving.model_metrics "
                      "WHERE training_source='commerce' ORDER BY entraine_le DESC LIMIT 3")
    if not lignes:
        st.info("Aucun modèle entraîné. Lancez la chaîne complète depuis « Plateforme Big Data ».")
        return
    m = pd.DataFrame(lignes).sort_values("auc_roc", ascending=False)
    champion = m[m["champion"]].iloc[0]
    paniers = pd.DataFrame(bd.table(
        "SELECT session_id,device,categorie_principale,valeur_panier,risque_abandon,niveau_risque,relance_autorisee "
        "FROM serving.abandon_risk WHERE a_achete_reel=0 ORDER BY risque_abandon DESC"))
    gauche, droite = st.columns(2, gap="small")
    with gauche, ui.carte("modeles", "Modèles comparés", f"AUC sur les jours les plus récents. Refusé en dessous de "
                          f"{str(SEUIL_AUC).replace('.', ',')}.", height="stretch"):
        st.echarts_chart(ui.barres([MODELES.get(x, x) for x in m["modele"]], m["auc_roc"],
                                   [f"{v:.3f}".replace(".", ",") for v in m["auc_roc"]],
                                   [ui.MAJORELLE if c else "#B9B4EC" for c in m["champion"]]),
                         height=130, key="auc", alt="AUC des trois modèles")
        en_service = float(champion["auc_roc"]) >= SEUIL_AUC
        st.badge(f"{MODELES.get(champion['modele'], champion['modele'])} "
                 + ("en service" if en_service else "refusé : AUC trop faible"), color="violet" if en_service else "red")
        st.caption(f"Précision-rappel (AUC PR) {ui.nombre(champion['auc_pr'], 2)}, F1 {ui.nombre(champion['f1'], 2)}. "
                   f"Entraîné le {champion['entraine_le']:%d/%m/%Y à %H:%M}.")
    with droite, ui.carte("risque", "Paniers non payés, par niveau de risque", "Valeur totale des paniers récents, en MAD", height="stretch"):
        if paniers.empty:
            st.info("Aucun panier à analyser pour le moment.")
        else:
            paniers["valeur_panier"] = paniers["valeur_panier"].astype(float).round()
            r = paniers.groupby("niveau_risque")["valeur_panier"].agg(["sum", "count"]).reindex(["élevé", "moyen", "faible"]).fillna(0)
            st.echarts_chart(ui.barres(["Risque élevé", "Risque moyen", "Risque faible"], r["sum"],
                                       [f"{ui.court(s)}  ({int(n)} paniers)" for s, n in zip(r["sum"], r["count"])],
                                       [ui.GRENADE, ui.SAFRAN, ui.CIEL])
                             | {"grid": {"left": 4, "right": 130, "top": 4, "bottom": 4, "containLabel": True}},
                             height=130, key="risques", alt="Valeur des paniers non payés par niveau de risque")
            st.caption("La relance n'est possible que pour les clients qui ont accepté le marketing.")
    if not paniers.empty:
        with ui.carte("paniers", "Paniers à relancer en premier", "Les 50 risques les plus élevés"):
            seulement = st.toggle("Seulement les clients qui acceptent la relance")
            t = paniers[paniers["relance_autorisee"]] if seulement else paniers
            t = t.head(50).assign(device=lambda x: x["device"].map(lambda v: LIBELLES.get(v, v)),
                                  risque_abandon=lambda x: x["risque_abandon"].astype(float) * 100)
            if t.empty:
                st.info("Aucun client de cette liste n'a accepté la relance.")
            else:
                st.dataframe(t.drop(columns="niveau_risque"), hide_index=True, height=380, column_config={
                    "session_id": "Session", "device": "Appareil", "categorie_principale": "Catégorie",
                    "valeur_panier": ui.mad("Panier"),
                    "risque_abandon": st.column_config.ProgressColumn("Risque d'abandon", format="%.0f %%", min_value=0,
                                                                      max_value=100, color=ui.GRENADE),
                    "relance_autorisee": st.column_config.CheckboxColumn("Relance acceptée")})
    st.caption("Données synthétiques. Les expériences complètes sont dans [MLflow](http://localhost:5000).")


# --------------------------------------------------------------------------- Qualité
PHRASES = {
    "expect_column_values_to_be_unique": "ne contient aucun doublon", "expect_column_values_to_not_be_null": "est toujours renseigné",
    "expect_column_values_to_be_in_set": "respecte la liste autorisée", "expect_column_values_to_be_between": "reste dans les limites",
    "expect_column_values_to_match_regex": "a le bon format",
    "reconciliation_evenements_cdc": "est identique dans les événements et dans la base"}


def en_clair(regle: str) -> str:
    """« expect_column_values_to_be_unique(event_id) » → « event_id ne contient aucun doublon »."""
    m = re.fullmatch(r"(\w+)\((.*)\)", regle)
    return f"{m[2]} {PHRASES[m[1]]}" if m and m[1] in PHRASES else regle


def _controles(lignes):
    t = pd.DataFrame(lignes)
    t["regle"] = t["expectation"].map(en_clair)
    t["resultat"] = t["success"].map(lambda ok: ["Réussi" if ok else "Échec"])
    st.dataframe(t.sort_values(["success", "layer", "dataset"])[["layer", "dataset", "regle", "resultat", "unexpected", "element_count", "run_at"]],
                 hide_index=True, column_config={
        "layer": "Couche", "dataset": "Table", "regle": st.column_config.TextColumn("Contrôle", width="large"),
        "resultat": st.column_config.MultiselectColumn("Résultat", options=["Réussi", "Échec"], color=["green", "red"]),
        "unexpected": st.column_config.NumberColumn("Écarts", format="localized"),
        "element_count": st.column_config.NumberColumn("Lignes", format="localized"),
        "run_at": DATE("Contrôlé le", format="DD/MM HH:mm")})


def qualite():
    autoriser()
    ui.entete("Qualité et métadonnées", "Contrôles Great Expectations et description de chaque table du lakehouse.")
    controles = bd.table("""SELECT DISTINCT ON (layer,dataset,expectation) layer,dataset,expectation,
        success,unexpected,element_count,run_at FROM serving.data_quality
        ORDER BY layer,dataset,expectation,run_at DESC""")
    catalogue = bd.table("SELECT table_name,couche,description,classification,retention,nb_colonnes,nb_lignes,amont "
                         "FROM serving.data_catalog WHERE present ORDER BY couche,table_name")
    publies = [x for x in controles if x["layer"] in ("silver", "gold")]
    entree = [x for x in controles if x["layer"] not in ("silver", "gold")]
    with st.grid(3, min_column_width=200):
        st.metric("Contrôles réussis", f"{sum(bool(x['success']) for x in publies)} sur {len(publies)}" if publies else "—", border=True)
        st.metric("Tables documentées", len(catalogue) or "—", border=True)
        st.metric("Lignes dans le lakehouse", ui.nombre(sum(c["nb_lignes"] for c in catalogue)) if catalogue else "—", border=True)
    tables, avant, meta = st.tabs(["Tables Silver et Gold", "À l'entrée, avant nettoyage", "Catalogue des données"])
    with tables:
        _controles(publies) if publies else st.info("Les contrôles apparaîtront après la chaîne Airflow.")
    with avant:
        st.caption("Les anomalies d'origine restent visibles ici. Les doublons sont retirés, les lignes invalides partent en quarantaine.")
        _controles(entree) if entree else st.info("Aucun lot contrôlé pour le moment.")
    with meta:
        if catalogue:
            st.dataframe(pd.DataFrame(catalogue), hide_index=True, column_config={
                "table_name": "Table", "couche": "Couche", "description": st.column_config.TextColumn("Contenu", width="large"),
                "classification": "Sensibilité", "retention": "Conservation", "nb_colonnes": "Colonnes",
                "nb_lignes": st.column_config.NumberColumn("Lignes", format="localized"), "amont": "Alimentée par"})
        else:
            st.info("Le catalogue est publié par la chaîne Airflow.")


# --------------------------------------------------------------------------- Protection des données
def gouvernance():
    autoriser(admin=True)
    ui.entete("Protection des données", "Demandes d'effacement et mesures RGPD appliquées dans la plateforme.")
    demandes = db.lire("SELECT id,user_id,requested_at,status,processed_at,detail FROM rgpd_requests ORDER BY id DESC LIMIT 50")
    attente = sum(r["status"] != "traitée" for r in demandes)
    with ui.carte("demandes", "Demandes d'effacement",
                  f"{attente} en attente, {len(demandes) - attente} traitées. Traitement chaque nuit par Airflow."):
        if demandes:
            t = pd.DataFrame(demandes)
            t["status"] = t["status"].map(lambda s: ["Traitée" if s == "traitée" else "En attente"])
            st.dataframe(t, hide_index=True, column_config={
                "id": "N°", "user_id": "Client", "requested_at": DATE("Demandée le", format="DD/MM/YYYY HH:mm"),
                "status": st.column_config.MultiselectColumn("État", options=["Traitée", "En attente"], color=["green", "orange"]),
                "processed_at": DATE("Traitée le", format="DD/MM/YYYY HH:mm"),
                "detail": st.column_config.TextColumn("Lignes effacées ou anonymisées", width="large")})
        else:
            st.info("Aucune demande. Un client peut en faire une depuis la page Confidentialité de la boutique.")
    with ui.carte("mesures", "Mesures en place"):
        a, b = st.columns(2, gap="large")
        a.markdown("**Identités**  \nNom et e-mail ne dépassent jamais la couche Bronze. Au-delà, chaque client devient une clé pseudonymisée.")
        a.markdown("**Conservation**  \nMessages bruts 180 jours, événements 24 mois, clients 3 ans après leur dernière commande.")
        b.markdown("**Accès**  \nUn rôle par usage : boutique, Spark, lecture BI. Compte bloqué 15 minutes après 5 échecs de connexion.")
        b.markdown("**Consentement**  \nAucune relance sans accord marketing, vérifié dans la base au moment du calcul.")
    st.caption("Prototype académique : ces contrôles ne constituent pas une certification juridique.")
