"""Pages publiques : connexion et inscription."""

import streamlit as st

import auth
import registre


def connexion():
    _, centre, _ = st.columns([1, 1.4, 1])
    with centre:
        st.title("Connexion")
        with st.form("connexion"):
            email = st.text_input("E-mail", placeholder="vous@exemple.ma")
            mdp = st.text_input("Mot de passe", type="password")
            ok = st.form_submit_button("Se connecter", type="primary", width="stretch")
        if ok:
            user, erreur = auth.connecter(email, mdp)
            if user and user["role"] == "CLIENT":
                user, erreur = None, "Cet espace est réservé à l'équipe. Les clients achètent sur la boutique : http://localhost:8000"
            if erreur:
                st.error(erreur)
            else:
                st.session_state.user = user
                st.session_state.flash = (f"Bonjour {user['nom']} !", "👋")
                st.rerun()
        st.caption("Espace réservé aux commerciaux et administrateurs.")
        st.link_button("Vous êtes client ? Aller à la boutique", "http://localhost:8000", icon="🛍️")


def inscription():
    _, centre, _ = st.columns([1, 1.4, 1])
    with centre:
        st.title("Créer un compte client")
        with st.form("inscription"):
            nom = st.text_input("Nom complet")
            email = st.text_input("E-mail", placeholder="vous@exemple.ma")
            mdp = st.text_input("Mot de passe", type="password",
                                help="Au moins 8 caractères, dont une lettre et un chiffre.")
            confirmation = st.text_input("Confirmer le mot de passe", type="password")
            ok = st.form_submit_button("Créer mon compte", type="primary", width="stretch")
        if ok:
            user, erreur = auth.inscrire(nom, email, mdp, confirmation)
            if erreur:
                st.error(erreur)
            else:
                st.session_state.user = user
                st.session_state.flash = ("Bienvenue ! Votre compte client est créé.", "🎉")
                st.rerun()
        st.page_link(registre.PAGES["connexion"], label="Déjà inscrit ? Se connecter", icon="🔑")
