"""Page publique : connexion de l'équipe."""

import streamlit as st

import auth


def connexion():
    st.space("large")
    _, marque, formulaire, _ = st.columns([0.35, 1.15, 1, 0.35], gap="large", vertical_alignment="center")
    with marque, st.container(key="marque", gap="medium"):
        st.image("static/logo-clair.svg", width=170)
        st.title("Les ventes de la boutique, minute par minute", anchor=False)
        st.caption("Chiffre d'affaires, alertes, prédiction d'abandon et qualité des données, réunis au même endroit.")
    with formulaire:
        st.header("Connexion", anchor=False)
        with st.form("connexion", border=False):
            email = st.text_input("E-mail", placeholder="vous@exemple.ma")
            mdp = st.text_input("Mot de passe", type="password")
            ok = st.form_submit_button("Se connecter", type="primary", width="stretch")
        if ok:
            user, erreur = auth.connecter(email, mdp)
            if user and user["role"] == "CLIENT":
                user, erreur = None, "Cet espace est réservé à l'équipe. Les clients achètent sur http://localhost:8000"
            if erreur:
                st.error(erreur)
            else:
                st.session_state.user = user
                st.session_state.flash = f"Bonjour {user['nom']}"
                st.rerun()
        st.link_button("Vous êtes client ? Ouvrir la boutique", "http://localhost:8000", type="tertiary",
                       icon=":material/storefront:")
