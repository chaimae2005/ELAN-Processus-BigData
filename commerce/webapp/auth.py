"""Inscription et connexion (mots de passe hachés avec bcrypt)."""

import re

import bcrypt

import db

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def inscrire(nom: str, email: str, mot_de_passe: str, confirmation: str):
    """Crée un compte CLIENT. Le rôle est imposé ici, jamais choisi par le formulaire.
    Renvoie (utilisateur, None) ou (None, message d'erreur)."""
    nom, email = nom.strip(), email.strip().lower()
    if len(nom) < 2:
        return None, "Le nom doit contenir au moins 2 caractères."
    if not EMAIL_RE.match(email):
        return None, "Adresse e-mail invalide."
    if len(mot_de_passe) < 8 or not re.search(r"\d", mot_de_passe) or not re.search(r"[A-Za-z]", mot_de_passe):
        return None, "Le mot de passe doit contenir au moins 8 caractères, dont une lettre et un chiffre."
    if mot_de_passe != confirmation:
        return None, "Les deux mots de passe ne correspondent pas."
    if db.lire_un("SELECT id FROM users WHERE email = %s", (email,)):
        return None, "Un compte existe déjà avec cette adresse e-mail."
    user = db.ecrire(
        "INSERT INTO users (nom, email, password_hash, role) VALUES (%s, %s, %s, 'CLIENT') "
        "RETURNING id, nom, email, role",
        (nom, email, db.hacher(mot_de_passe)), retour=True,
    )
    db.journaliser(user["id"], "INSCRIPTION", "espace pro")
    return user, None


MAX_ECHECS, BLOCAGE_MIN = 5, 15


def compte_bloque(user_id) -> bool:
    """Vrai après 5 échecs en 15 minutes depuis la dernière connexion réussie."""
    return db.lire_un("""SELECT count(*) AS n FROM audit_log WHERE user_id = %s AND action = 'ECHEC_CONNEXION'
                         AND created_at > now() - make_interval(mins => %s)
                         AND id > COALESCE((SELECT max(id) FROM audit_log WHERE user_id = %s AND action = 'CONNEXION'), 0)""",
                      (user_id, BLOCAGE_MIN, user_id))["n"] >= MAX_ECHECS


def connecter(email: str, mot_de_passe: str):
    """Renvoie (utilisateur, None) ou (None, message d'erreur)."""
    email = email.strip().lower()
    user = db.lire_un("SELECT id, nom, email, role, active, password_hash FROM users WHERE email = %s", (email,))
    if user and compte_bloque(user["id"]):
        return None, f"Trop de tentatives. Réessayez dans {BLOCAGE_MIN} minutes."
    # Même message dans les deux cas pour ne pas révéler quels e-mails existent
    try:
        password_ok = bool(user) and bcrypt.checkpw(mot_de_passe.encode(), user["password_hash"].encode())
    except ValueError:
        password_ok = False
    if not password_ok:
        if user:
            db.journaliser(user["id"], "ECHEC_CONNEXION", "espace pro")
        return None, "E-mail ou mot de passe incorrect."
    if not user["active"]:
        return None, "Ce compte est désactivé. Contactez l'administrateur."
    db.journaliser(user["id"], "CONNEXION")
    return {k: user[k] for k in ("id", "nom", "email", "role")}, None


def rafraichir(user):
    """Relit le compte à chaque page : un compte désactivé ou un rôle changé s'applique tout de suite."""
    frais = db.lire_un("SELECT id, nom, email, role, active FROM users WHERE id = %s", (user["id"],))
    # Les clients achètent sur la boutique (port 8000) : ils n'ont pas accès à cet espace.
    if not frais or not frais["active"] or frais["role"] == "CLIENT":
        return None
    return {k: frais[k] for k in ("id", "nom", "email", "role")}
