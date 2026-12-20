"""Accès à PostgreSQL : connexion partagée, petites fonctions de requête, données de départ."""

import os
import secrets
from contextlib import contextmanager

import bcrypt
import psycopg2
import psycopg2.extras
import psycopg2.pool
import streamlit as st


@st.cache_resource
def _pool():
    return psycopg2.pool.ThreadedConnectionPool(
        1, 10,
        host=os.environ.get("PG_HOST", "127.0.0.1"),
        port=int(os.environ.get("PG_PORT", "15432")),
        dbname=os.environ.get("POSTGRES_DB", "commerce"),
        user=os.environ.get("POSTGRES_USER", "commerce"),
        password=os.environ.get("POSTGRES_PASSWORD", "change-moi"),
        connect_timeout=5,
        options="-c timezone=" + os.environ.get("APP_TIMEZONE", "Africa/Casablanca"),
    )


@contextmanager
def connexion():
    pool = _pool()
    conn = pool.getconn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def lire(sql, params=None):
    """SELECT → liste de dictionnaires."""
    with connexion() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def lire_un(sql, params=None):
    lignes = lire(sql, params)
    return lignes[0] if lignes else None


def ecrire(sql, params=None, retour=False):
    """INSERT / UPDATE / DELETE. Avec retour=True, renvoie la première ligne de RETURNING."""
    with connexion() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params)
        return dict(cur.fetchone()) if retour else None


def journaliser(user_id, action, cible=None):
    ecrire("INSERT INTO audit_log (user_id, action, target) VALUES (%s, %s, %s)", (user_id, action, cible))


def hacher(mot_de_passe: str) -> str:
    return bcrypt.hashpw(mot_de_passe.encode(), bcrypt.gensalt()).decode()


# ---------------------------------------------------------------------------
# Données de départ (exécutées une fois, si les tables sont vides)
# ---------------------------------------------------------------------------
CATALOGUE = [
    ("Smartphone Nova X", "Écran 6,5\", 128 Go, double SIM", "📱", 249900, "Électronique"),
    ("Écouteurs sans fil Pulse", "Réduction de bruit, 24 h d'autonomie", "🎧", 59900, "Électronique"),
    ("Montre connectée Fit 2", "Cardio, GPS, étanche", "⌚", 89900, "Électronique"),
    ("Ordinateur portable Lite 14", "Intel i5, 16 Go RAM, SSD 512 Go", "💻", 699900, "Électronique"),
    ("Veste en jean", "Coupe droite, coton bio", "🧥", 39900, "Mode"),
    ("Baskets City Run", "Semelle légère, tailles 36 à 46", "👟", 54900, "Mode"),
    ("Sac à dos Urban", "Compartiment ordinateur 15\"", "🎒", 29900, "Mode"),
    ("Cafetière expresso", "15 bars, réservoir 1,2 L", "☕", 119900, "Maison"),
    ("Lampe de bureau LED", "3 intensités, port USB", "💡", 19900, "Maison"),
    ("Set de 4 coussins", "Housses lavables", "🛋️", 24900, "Maison"),
    ("Coffret soin visage", "Crème, sérum et nettoyant", "🧴", 34900, "Beauté"),
    ("Parfum Ambre 50 ml", "Eau de parfum", "🌸", 44900, "Beauté"),
    ("Tapis de yoga", "Antidérapant, 6 mm", "🧘", 17900, "Sport"),
    ("Haltères réglables 2 × 10 kg", "Disques en fonte", "🏋️", 64900, "Sport"),
    ("Ballon de football", "Taille 5, cousu main", "⚽", 14900, "Sport"),
]

COMPTES_DE_DEPART = [
    ("Administrateur", "admin@elan.ma", "Admin@2026", "ADMIN"),
    ("Commercial", "commercial@elan.ma", "Commercial@2026", "COMMERCIAL"),
]


@st.cache_resource
def initialiser():
    """Ajoute le catalogue et les comptes Admin / Commercial s'ils n'existent pas."""
    if lire_un("SELECT COUNT(*) AS n FROM products")["n"] == 0:
        for nom, desc, emoji, prix, cat in CATALOGUE:
            ecrire(
                "INSERT INTO products (nom, description, image_url, prix_cents, categorie) VALUES (%s,%s,%s,%s,%s)",
                (nom, desc, emoji, prix, cat),
            )
    for nom, email, mdp, role in COMPTES_DE_DEPART:
        if not lire_un("SELECT id FROM users WHERE email = %s", (email,)):
            ecrire(
                "INSERT INTO users (nom, email, password_hash, role) VALUES (%s,%s,%s,%s)",
                (nom, email, hacher(mdp), role),
            )
    return True




def mad(cents) -> str:
    """Formate des centimes en MAD : 249900 → '2 499,00 MAD'."""
    cents = int(cents or 0)
    entier, reste = divmod(abs(cents), 100)
    texte = f"{entier:,}".replace(",", " ") + f",{reste:02d} MAD"
    return "-" + texte if cents < 0 else texte


def mad_court(cents) -> str:
    """Version courte pour les indicateurs : 61327150 → '613 272 MAD'."""
    return f"{round(int(cents or 0) / 100):,}".replace(",", " ") + " MAD"
