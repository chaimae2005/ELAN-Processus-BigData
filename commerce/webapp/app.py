"""ÉLAN Big Data — Application Web de suivi des ventes en temps réel (Streamlit).

Lancer :  streamlit run webapp/app.py   (ou via Docker : service « commerce-webapp », http://localhost:8501)
"""

import streamlit as st

st.set_page_config(page_title="ÉLAN · Processus décisionnel Big Data", page_icon="📈", layout="wide")

import auth  # noqa: E402
import db  # noqa: E402
import registre  # noqa: E402
from vues import admin, client, commercial, public  # noqa: E402
from vues import bigdata


try:
    db.initialiser()
except Exception as e:  # base pas encore prête
    st.error("Impossible de joindre la base PostgreSQL. Vérifiez que le conteneur « postgres » tourne.")
    st.caption(f"Détail : {type(e).__name__}")
    st.stop()

# Le compte est relu à chaque affichage (désactivation ou changement de rôle immédiats)
if st.session_state.get("user"):
    st.session_state.user = auth.rafraichir(st.session_state.user)
user = st.session_state.get("user")

P = registre.PAGES
P["connexion"] = st.Page(public.connexion, title="Connexion", icon="🔑", url_path="connexion", default=not user)
P["inscription"] = st.Page(public.inscription, title="Inscription", icon="📝", url_path="inscription")
P["boutique"] = st.Page(client.boutique, title="Boutique", icon="🛍️", url_path="boutique",
                        default=bool(user) and user["role"] == "CLIENT")
P["mes_commandes"] = st.Page(client.mes_commandes, title="Mes commandes", icon="📦", url_path="mes-commandes")
P["dashboard"] = st.Page(commercial.dashboard, title="Vue d’ensemble", icon=":material/dashboard:", url_path="dashboard",
                         default=bool(user) and user["role"] != "CLIENT")
P["alertes"] = st.Page(commercial.alertes, title="Alertes", icon="🚨", url_path="alertes")
P["comptes"] = st.Page(admin.comptes, title="Comptes", icon="👥", url_path="admin-comptes")
P["catalogue"] = st.Page(admin.catalogue, title="Catalogue", icon="🗂️", url_path="admin-catalogue")
P["seuils"] = st.Page(admin.seuils, title="Seuils d'alerte", icon="🎚️", url_path="admin-seuils")
P["pipeline"] = st.Page(admin.pipeline, title="Pipeline", icon="🛰️", url_path="admin-pipeline")
P["bigdata"] = st.Page(bigdata.plateforme, title="Plateforme Big Data", icon="🧩", url_path="bigdata")
P["cube"] = st.Page(bigdata.cube, title="Cube analytique", icon="📐", url_path="cube")
P["modeles"] = st.Page(bigdata.modeles, title="Modèles ML", icon="🔮", url_path="modeles")
P["qualite"] = st.Page(bigdata.qualite, title="Qualité et catalogue", icon="✅", url_path="qualite")
P["rgpd"] = st.Page(bigdata.gouvernance, title="Gouvernance et RGPD", icon="🔐", url_path="gouvernance")


def deconnexion():
    db.journaliser(st.session_state.user["id"], "DECONNEXION")
    for cle in list(st.session_state.keys()):
        del st.session_state[cle]
    st.rerun()


if not user:
    navigation = [P["connexion"]]
elif user["role"] == "CLIENT":
    # Les clients achètent sur la boutique Élan (http://localhost:8000)
    navigation = {"Boutique": [P["boutique"], P["mes_commandes"]]}
else:
    navigation = {"Suivi des ventes": [P["dashboard"], P["alertes"]]}
    navigation["Processus décisionnel Big Data"] = [P["bigdata"], P["cube"], P["modeles"], P["qualite"]]
    if user["role"] == "ADMIN":
        navigation["Administration"] = [P["comptes"], P["catalogue"], P["seuils"], P["pipeline"]]
        navigation["Administration"].append(P["rgpd"])

page = st.navigation(navigation)

with st.sidebar:
    st.markdown("### 📈 ÉLAN Big Data")
    st.caption("Processus décisionnel Big Data")
    if user:
        libelle = {"ADMIN": "Administrateur", "COMMERCIAL": "Commercial", "CLIENT": "Client"}[user["role"]]
        st.markdown(f"**{user['nom']}**  \n{user['email']}")
        st.caption(f"Rôle : {libelle}")
        if st.button("Se déconnecter", icon="🚪", width="stretch"):
            deconnexion()

if "flash" in st.session_state:
    texte, icone = st.session_state.pop("flash")
    st.toast(texte, icon=icone)

page.run()
