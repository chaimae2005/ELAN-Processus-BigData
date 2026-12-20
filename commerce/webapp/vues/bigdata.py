"""Nouvelles pages de la matière, intégrées à la navigation et au style du ELAN."""
import pandas as pd
import streamlit as st
import bigdata_db as bd
import db


def autoriser(admin=False):
    roles = ("ADMIN",) if admin else ("ADMIN", "COMMERCIAL")
    if st.session_state.get("user", {}).get("role") not in roles:
        st.error("Accès réservé à l'équipe.")
        st.stop()


def plateforme():
    autoriser()
    st.title("🧩 Plateforme Big Data")
    st.caption("La boutique Élan alimente maintenant un lakehouse Delta, en architecture Kappa.")
    @st.fragment(run_every=15)
    def traitements():
        columns = st.columns(2)
        for column, dag, title, button in [
            (columns[0], "elan_chaine_complete", "Cube et modèles", "Calculer le cube et les modèles"),
            (columns[1], "elan_rejeu_kappa", "Rejeu Kappa", "Comparer les logiques Kappa v1 et v2"),
        ]:
            with column, st.container(border=True):
                st.subheader(title, anchor=False)
                try:
                    runs = bd.airflow(dag).get("dag_runs", [])
                    active = [r for r in runs if r["state"] in ("queued", "running")]
                    current = next((r for r in active if r["state"]=="running"), runs[0] if runs else None)
                    if current:
                        state = current["state"]
                        labels = {"running":"En cours", "queued":"En attente", "success":"Terminé avec succès", "failed":"Échec"}
                        st.badge(labels.get(state,state), color="green" if state=="success" else
                                 "red" if state=="failed" else "blue" if state=="running" else "orange")
                        if state=="running":
                            tasks = [t for t in bd.airflow_tasks(dag,current["dag_run_id"]) if t["state"]!="removed"]
                            done = sum(t["state"]=="success" for t in tasks)
                            if tasks:
                                st.progress(done/len(tasks), text=f"{done}/{len(tasks)} étapes terminées")
                            ongoing = [t["task_id"].split(".")[-1].replace("_"," ") for t in tasks if t["state"]=="running"]
                            if ongoing:
                                st.caption("Étape en cours : " + ", ".join(ongoing))
                        waiting = sum(r["state"]=="queued" for r in active)
                        if waiting:
                            st.caption(f"{waiting} demande(s) en attente. Les calculs sont exécutés à tour de rôle pour préserver la RAM.")
                        if state=="failed":
                            st.error("Le dernier traitement a échoué. Consultez les tâches et leurs journaux dans Airflow avant de relancer.")
                    else:
                        st.caption("Aucune exécution pour le moment.")
                    if st.session_state.user["role"]=="ADMIN":
                        if st.button(button, key="trigger_"+dag, disabled=bool(active), type="primary" if dag=="elan_chaine_complete" else "secondary"):
                            result = bd.airflow(dag,trigger=True)
                            st.toast("Traitement déjà demandé." if result.get("already_active") else "Traitement demandé. Le suivi se met à jour automatiquement.")
                            st.rerun(scope="fragment")
                except Exception:
                    st.warning("Le suivi Airflow est momentanément indisponible. Réessayez après son démarrage.")
        st.caption("État des traitements actualisé automatiquement toutes les 15 secondes.")
    traitements()
    st.graphviz_chart('''digraph {
      rankdir=LR; node [shape=box,style=rounded,fontname="Arial"];
      "Boutique Élan" -> PostgreSQL -> Debezium -> Kafka;
      "Boutique Élan" -> Kafka;
      Kafka -> "Bronze Delta" -> "Silver Delta" -> "Gold Delta";
      "Silver Delta" -> "Great Expectations" [dir=both];
      "Gold Delta" -> "Cube SQL";
      "Gold Delta" -> "MLlib / MLflow";
      "Gold Delta" -> "Dashboard Élan / Superset / Grafana";
      Airflow -> "Gold Delta" [style=dashed];
    }''')
    if st.button("Actualiser les traitements"):
        st.rerun()
    health = bd.lire("SELECT query_name AS flux,batch_id AS lot,rows_in AS lignes,rows_valid AS valides,"
                    "rows_invalid AS quarantaine,updated_at AS derniere_execution FROM serving.stream_health")
    if health:
        st.dataframe(pd.DataFrame(health), hide_index=True)
    else:
        st.info("Le premier lot Silver est en cours de préparation.")
    runtime = bd.table("SELECT query_name AS flux,active,last_batch_id AS lot,updated_at AS heartbeat "
                       "FROM serving.pipeline_runtime ORDER BY query_name")
    if runtime:
        st.dataframe(pd.DataFrame(runtime), hide_index=True)
    own = db.lire_un("SELECT count(*) AS n, max(updated_at) AS dernier FROM kpi_1min WHERE category='ALL'")
    a, b = st.columns(2)
    a.metric("Minutes de la boutique traitées par Spark", own["n"])
    b.metric("Dernière publication", str(own["dernier"] or "En attente"))
    st.caption("Les KPI du dashboard gardent leur format. Spark les alimente après Bronze, Silver et Gold.")
    st.subheader("Rejeu Kappa : changement de logique")
    replays = bd.table("SELECT run_at,logic_version,source,sessions_v1,sessions_replay,vues_v1,vues_replay,ca,mode "
                       "FROM serving.replay_runs ORDER BY run_at DESC LIMIT 5")
    if replays:
        st.dataframe(pd.DataFrame(replays), hide_index=True)
        st.caption("La logique v2 exclut les robots sur le même journal Kafka. La comparaison préserve les paiements et le CA.")
    else:
        st.info("Le DAG elan_rejeu_kappa publiera ici la comparaison après son exécution.")
    st.subheader("Outils de la plateforme", anchor=False)
    a, b = st.columns(2)
    a.link_button("Airflow", "http://localhost:8080")
    a.caption("Orchestration et suivi des traitements.")
    b.link_button("MLflow", "http://localhost:5000")
    b.caption("Expériences, métriques et registre des modèles.")
    a.link_button("Superset", "http://localhost:8088/superset/dashboard/elan/")
    a.caption("Analyse métier et tableaux de bord.")
    b.link_button("Grafana", "http://localhost:3000")
    b.caption("Monitoring des flux et des services.")
    st.info("Exécution actuelle : Spark local pour limiter la RAM. Le déploiement distribué configure un master et deux workers.")


def cube():
    autoriser()
    st.title("📐 Cube analytique")
    st.caption("Spark SQL GROUP BY CUBE : mois, catégorie, moyen de paiement, appareil et ville. Montants en MAD.")
    rows = bd.table("SELECT * FROM serving.sales_cube ORDER BY niveau_agregation LIMIT 20000")
    if not rows:
        st.info("Le cube sera disponible après le traitement Gold dans Airflow.")
        return
    frame = pd.DataFrame(rows)
    for col in ["mois", "categorie", "moyen_paiement", "appareil", "ville"]:
        options = sorted(frame[col].dropna().unique().tolist())
        options = ["Afficher tous les niveaux"] + options
        choice = st.selectbox(col.replace("_", " ").capitalize(), options, key="bd_"+col)
        if choice != options[0]:
            frame = frame[frame[col] == choice]
    st.dataframe(frame, hide_index=True)
    st.download_button("Exporter en CSV", frame.to_csv(index=False).encode("utf-8-sig"), "cube-elan.csv", "text/csv")
    st.caption("Le cube contient des sous-totaux : n'additionnez pas plusieurs niveaux d'agrégation.")


def modeles():
    autoriser()
    st.title("🔮 Modèles et risque d'abandon")
    st.write("Question : un panier aboutira-t-il à un paiement ? Les modèles utilisent les vues, les ajouts, "
             "la valeur du panier et l'historique disponible avant la session.")
    rows = bd.table("SELECT modele,auc_roc,auc_pr,f1,champion,entraine_le FROM serving.model_metrics "
                    "WHERE training_source='commerce' ORDER BY entraine_le DESC LIMIT 3")
    if not rows:
        st.info("Aucun modèle publié pour le moment. Le DAG Airflow entraîne et évalue les candidats Spark MLlib.")
    else:
        st.dataframe(pd.DataFrame(rows), hide_index=True)
    scores = bd.table("SELECT session_id,device,categorie_principale,valeur_panier,risque_abandon,"
                      "niveau_risque,relance_autorisee FROM serving.abandon_risk "
                      "ORDER BY risque_abandon DESC LIMIT 50")
    if scores:
        st.subheader("Paniers récents")
        st.dataframe(pd.DataFrame(scores), hide_index=True)
    st.caption("Les données de démonstration sont synthétiques. La relance exige un consentement et une validation métier.")
    st.link_button("Consulter les expériences MLflow", "http://localhost:5000")


def qualite():
    autoriser()
    st.title("✅ Qualité et catalogue")
    checks = bd.table("""SELECT DISTINCT ON (layer,dataset,expectation) layer,dataset,expectation,
        success,unexpected,element_count,run_at FROM serving.data_quality
        ORDER BY layer,dataset,expectation,run_at DESC""")
    if checks:
        published = [x for x in checks if x['layer'] in ('silver', 'gold')]
        incoming = [x for x in checks if x['layer'] not in ('silver', 'gold')]
        st.metric("Contrôles Silver / Gold réussis",
                  f"{sum(bool(x['success']) for x in published)} / {len(published)}")
        st.dataframe(pd.DataFrame(published), hide_index=True,
                     alt="Derniers contrôles de qualité des données nettoyées Silver et des agrégats Gold")
        if incoming:
            with st.expander("Contrôles à l'entrée, avant nettoyage"):
                st.caption("Les anomalies d'entrée restent visibles ici. Les doublons sont dédupliqués avant publication ; "
                           "les autres lignes invalides sont placées en quarantaine.")
                st.dataframe(pd.DataFrame(incoming), hide_index=True,
                             alt="Résultats bruts avant déduplication et validation Silver")
    else:
        st.info("En attente du premier contrôle Great Expectations.")
    st.subheader("Catalogue de métadonnées et lignage")
    catalog = bd.table("SELECT table_name,couche,classification,retention,nb_lignes,amont,present "
                       "FROM serving.data_catalog ORDER BY couche,table_name")
    if catalog:
        st.dataframe(pd.DataFrame(catalog), hide_index=True)
    else:
        st.info("Le DAG Airflow publie le catalogue depuis governance/catalog.yaml.")
    st.caption("Les lignes invalides restent dans la quarantaine Silver avec les règles violées.")


def gouvernance():
    autoriser(admin=True)
    st.title("🔐 Gouvernance et données personnelles")
    st.write("Les rôles séparent la boutique, l'écriture Spark et la lecture BI. "
             "Le lakehouse Silver remplace les identifiants client par une clé pseudonymisée.")
    reqs = db.lire("SELECT id,user_id,requested_at,status,processed_at,detail FROM rgpd_requests ORDER BY id DESC LIMIT 50")
    if reqs:
        st.dataframe(pd.DataFrame(reqs), hide_index=True)
    else:
        st.info("Aucune demande d'effacement reçue depuis la boutique.")
    st.caption("Les contrôles du prototype ne constituent pas une certification juridique. "
               "Les durées de conservation et les habilitations doivent être validées avant un usage réel.")
