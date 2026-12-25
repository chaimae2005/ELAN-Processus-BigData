"""ÉLAN Big Data — tableau de bord de l'équipe (Streamlit).

Lancer :  streamlit run webapp/app.py   (ou via Docker : service « commerce-webapp », http://localhost:8501)
"""

import streamlit as st

st.set_page_config(page_title="ÉLAN, pilotage", page_icon="static/icone.svg", layout="wide")

import auth  # noqa: E402
import db  # noqa: E402
import registre  # noqa: E402
import ui  # noqa: E402
from vues import admin, bigdata, commercial, public  # noqa: E402

st.html(ui.CSS)

try:
    db.initialiser()
except Exception as e:  # base pas encore prête
    st.error("Impossible de joindre la base PostgreSQL. Vérifiez que le conteneur « postgres » tourne, puis actualisez.")
    st.caption(f"Détail : {type(e).__name__}")
    st.stop()

# Le compte est relu à chaque affichage (désactivation ou changement de rôle immédiats)
if st.session_state.get("user"):
    st.session_state.user = auth.rafraichir(st.session_state.user)
user = st.session_state.get("user")


def page(cle, fonction, titre, icone, chemin, **options):
    registre.PAGES[cle] = st.Page(fonction, title=titre, icon=f":material/{icone}:", url_path=chemin, **options)
    return registre.PAGES[cle]


connexion = page("connexion", public.connexion, "Connexion", "login", "connexion", default=not user)
MENU = {
    "Pilotage": [
        page("dashboard", commercial.dashboard, "Vue d'ensemble", "space_dashboard", "dashboard", default=bool(user)),
        page("alertes", commercial.alertes, "Alertes", "notifications", "alertes"),
    ],
    "Analyse": [
        page("cube", bigdata.cube, "Cube des ventes", "deployed_code", "cube"),
        page("modeles", bigdata.modeles, "Prédiction d'abandon", "network_intelligence", "modeles"),
    ],
    "Données": [
        page("bigdata", bigdata.plateforme, "Plateforme Big Data", "account_tree", "bigdata"),
        page("qualite", bigdata.qualite, "Qualité et métadonnées", "verified", "qualite"),
    ],
}
ADMINISTRATION = [
    page("catalogue", admin.catalogue, "Produits", "inventory_2", "admin-catalogue"),
    page("comptes", admin.comptes, "Comptes", "group", "admin-comptes"),
    page("seuils", admin.seuils, "Seuils d'alerte", "tune", "admin-seuils"),
    page("pipeline", admin.pipeline, "Supervision", "monitoring", "admin-pipeline"),
    page("rgpd", bigdata.gouvernance, "Protection des données", "shield_person", "gouvernance"),
]


def deconnexion():
    db.journaliser(st.session_state.user["id"], "DECONNEXION")
    for cle in list(st.session_state.keys()):
        del st.session_state[cle]
    st.rerun()


if not user:
    # Toutes les adresses restent connues : actualiser /cube redemande la connexion, puis revient sur /cube.
    st.navigation([connexion, *(p for groupe in MENU.values() for p in groupe), *ADMINISTRATION], position="hidden")
    public.connexion()
    st.stop()

if user["role"] == "ADMIN":
    MENU["Administration"] = ADMINISTRATION
courante = st.navigation(MENU, expanded=True)
st.logo("static/logo-clair.svg", icon_image="static/logo-sombre.svg", size="large")
with st.sidebar.container(gap="xsmall"):
    libelle = {"ADMIN": "Administrateur", "COMMERCIAL": "Commercial"}[user["role"]]
    st.markdown(f"**{user['nom']}**")
    st.caption(user["email"] if user["nom"] == libelle else f"{libelle}, {user['email']}")
    if st.button("Se déconnecter", icon=":material/logout:", type="tertiary"):
        deconnexion()

if "flash" in st.session_state:
    st.toast(st.session_state.pop("flash"), icon=":material/check_circle:")

courante.run()
