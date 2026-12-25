"""ÉLAN Big Data — Boutique en ligne « Élan » : API (FastAPI) + site Web (dossier static/).

Chaque action du client (visite, produit vu, ajout au panier, commande, paiement) est
enregistrée dans PostgreSQL et publiée dans Kafka pour le traitement temps réel.

Lancer en local :  uvicorn main:app --reload --port 8000   (depuis le dossier boutique/)
"""

import os
import re
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

import bcrypt
import psycopg2
import psycopg2.extras
import psycopg2.pool
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from starlette.middleware.sessions import SessionMiddleware
from bigdata_events import publier_bigdata

ICI = Path(__file__).parent
app = FastAPI(title="ÉLAN — Boutique en ligne", docs_url="/api/docs", redoc_url=None)
app.add_middleware(
    SessionMiddleware,
    secret_key=os.environ.get("BOUTIQUE_SECRET", "change-moi-boutique-secret"),
    session_cookie="elan_session",
    max_age=7 * 24 * 3600,
    same_site="lax",
)

# ---------------------------------------------------------------------------
# Base de données
# ---------------------------------------------------------------------------
_pool = None


def pool():
    global _pool
    if _pool is None:
        _pool = psycopg2.pool.ThreadedConnectionPool(
            1, 10,
            host=os.environ.get("PG_HOST", "127.0.0.1"),
            port=int(os.environ.get("PG_PORT", "15432")),
            dbname=os.environ.get("POSTGRES_DB", "commerce"),
            user=os.environ.get("POSTGRES_USER", "commerce"),
            password=os.environ.get("POSTGRES_PASSWORD", "change-moi"),
            connect_timeout=5,
            options="-c timezone=Africa/Casablanca",
        )
    return _pool


@contextmanager
def curseur():
    conn = pool().getconn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool().putconn(conn)


def lire(sql, params=None):
    with curseur() as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def lire_un(sql, params=None):
    lignes = lire(sql, params)
    return lignes[0] if lignes else None


# ---------------------------------------------------------------------------
# Kafka (facultatif : si Kafka est arrêté, la boutique fonctionne quand même)
# ---------------------------------------------------------------------------
_producteur = None


def producteur():
    global _producteur
    if _producteur is None and os.environ.get("KAFKA_BOOTSTRAP"):
        try:
            from confluent_kafka import Producer
            _producteur = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
                                    "message.timeout.ms": 5000, "client.id": "boutique"})
        except Exception:
            _producteur = False
    return _producteur or None


MOTEURS = ("google.", "bing.", "duckduckgo.", "yahoo.", "ecosia.", "qwant.")
RESEAUX = ("facebook.", "instagram.", "tiktok.", "linkedin.", "youtube.", "pinterest.", "whatsapp.", "t.co", "x.com")


def appareil(request: Request) -> str:
    """Type d'appareil déduit du navigateur (l'en-tête complet n'est jamais conservé)."""
    ua = request.headers.get("user-agent", "").lower()
    if re.search(r"bot\b|crawler|spider", ua):
        return "bot"
    if "ipad" in ua or "tablet" in ua or ("android" in ua and "mobile" not in ua):
        return "tablet"
    return "mobile" if re.search(r"mobi|iphone|android", ua) else "desktop"


def canal(request: Request) -> str:
    """Canal d'acquisition : paramètres utm_* d'abord, puis site de provenance."""
    if appareil(request) == "bot":
        return "crawler"
    utm = (request.query_params.get("utm_medium", "") + " " + request.query_params.get("utm_source", "")).lower()
    if re.search(r"mail|newsletter", utm):
        return "email"
    if re.search(r"\b(cpc|ppc|ads?|paid)\b", utm):
        return "ads"
    hote = (urlparse(request.headers.get("referer", "")).hostname or "").lower() + "."
    if "social" in utm or any(hote.startswith(r) or "." + r in hote for r in RESEAUX):
        return "social"
    if any(hote.startswith(m) or "." + m in hote for m in MOTEURS):
        return "search"
    return "direct"


def publier(request: Request, event_type, customer_id=None, order_id=None, product_id=None,
            category=None, amount=None, qty=1, city=None, payment_method=None):
    session_id = request.session.setdefault("sid", f"s-{uuid.uuid4().hex[:12]}")
    evenement = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "source": "boutique",
        "session_id": session_id,
        "customer_id": f"c-{customer_id}" if customer_id else None,
        "order_id": f"o-{order_id}" if order_id else None,
        "product_id": f"p-{product_id}" if product_id else None,
        "category": category,
        "amount": amount,
        "qty": qty,
        "device": appareil(request),
        "traffic_source": request.session.get("canal", "direct"),
        "city": city,
        "payment_method": payment_method,
    }
    p = producteur()
    if p is None:
        return
    try:
        publier_bigdata(p, evenement, debut=not request.session.get("bigdata_started", False))
        request.session["bigdata_started"] = True
        p.poll(0)
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Comptes
# ---------------------------------------------------------------------------
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def utilisateur(request: Request, obligatoire=True):
    uid = request.session.get("uid")
    user = lire_un("SELECT id, nom, email, role, active, city FROM users WHERE id = %s", (uid,)) if uid else None
    if not user or not user["active"]:
        request.session.pop("uid", None)
        if obligatoire:
            raise HTTPException(401, "Connectez-vous pour continuer.")
        return None
    return user


def public(user):
    return {"id": user["id"], "nom": user["nom"], "email": user["email"], "role": user["role"]}


class Inscription(BaseModel):
    nom: str = Field(max_length=100)
    email: str = Field(max_length=255)
    mot_de_passe: str = Field(max_length=200)


class Connexion(BaseModel):
    email: str = Field(max_length=255)
    mot_de_passe: str = Field(max_length=200)


class Consentement(BaseModel):
    accord: bool


@app.get("/api/confidentialite")
def confidentialite(request: Request):
    user = utilisateur(request)
    return lire_un("SELECT consent_marketing FROM users WHERE id=%s", (user["id"],))


@app.post("/api/confidentialite/consentement")
def consentement(data: Consentement, request: Request):
    user = utilisateur(request)
    with curseur() as cur:
        cur.execute("UPDATE users SET consent_marketing=%s WHERE id=%s", (data.accord, user["id"]))
        cur.execute("INSERT INTO audit_log(user_id,action,target) VALUES (%s,'CONSENTEMENT_MARKETING',%s)",
                    (user["id"], str(data.accord)))
    return {"ok": True, "consent_marketing": data.accord}


@app.get("/api/mes-donnees")
def mes_donnees(request: Request):
    from fastapi.responses import JSONResponse
    from fastapi.encoders import jsonable_encoder
    user = utilisateur(request)
    export = {
        "compte": public(user),
        "preferences": lire_un("SELECT consent_marketing,city,created_at FROM users WHERE id=%s", (user["id"],)),
        "commandes": lire("SELECT id,statut,total_cents,payment_method,city,created_at FROM orders WHERE customer_id=%s", (user["id"],)),
        "lignes": lire("SELECT l.* FROM order_lines l JOIN orders o ON o.id=l.order_id WHERE o.customer_id=%s", (user["id"],)),
        "paiements": lire("SELECT p.* FROM payments p JOIN orders o ON o.id=p.order_id WHERE o.customer_id=%s", (user["id"],)),
    }
    return JSONResponse(jsonable_encoder(export), headers={"Content-Disposition": 'attachment; filename="mes-donnees-elan.json"'})


@app.post("/api/confidentialite/effacement")
def effacement(request: Request):
    user = utilisateur(request)
    with curseur() as cur:
        cur.execute("INSERT INTO rgpd_requests(user_id) VALUES (%s) RETURNING id", (user["id"],))
        request_id = cur.fetchone()["id"]
        cur.execute("UPDATE users SET active=false,consent_marketing=false WHERE id=%s", (user["id"],))
        cur.execute("INSERT INTO audit_log(user_id,action) VALUES (%s,'DEMANDE_EFFACEMENT')", (user["id"],))
    request.session.pop("uid", None)
    return {"ok": True, "demande": request_id, "status": "en attente"}


@app.get("/confidentialite")
def page_confidentialite():
    return FileResponse(ICI / "static" / "confidentialite.html")


@app.post("/api/inscription")
def inscription(data: Inscription, request: Request):
    nom, email = data.nom.strip(), data.email.strip().lower()
    if len(nom) < 2:
        raise HTTPException(400, "Le nom doit contenir au moins 2 caractères.")
    if not EMAIL_RE.match(email):
        raise HTTPException(400, "Adresse e-mail invalide.")
    mdp = data.mot_de_passe
    if len(mdp) < 8 or not re.search(r"\d", mdp) or not re.search(r"[A-Za-z]", mdp):
        raise HTTPException(400, "Mot de passe : au moins 8 caractères, dont une lettre et un chiffre.")
    if lire_un("SELECT id FROM users WHERE email = %s", (email,)):
        raise HTTPException(409, "Un compte existe déjà avec cette adresse e-mail.")
    hache = bcrypt.hashpw(mdp.encode(), bcrypt.gensalt()).decode()
    with curseur() as cur:
        # Le rôle est imposé par le serveur : une inscription crée toujours un CLIENT
        cur.execute("INSERT INTO users (nom, email, password_hash, role) VALUES (%s, %s, %s, 'CLIENT') "
                    "RETURNING id, nom, email, role", (nom, email, hache))
        user = dict(cur.fetchone())
        cur.execute("INSERT INTO audit_log (user_id, action, target) VALUES (%s, 'INSCRIPTION', 'boutique')",
                    (user["id"],))
    request.session["uid"] = user["id"]
    return public(user)


MAX_ECHECS, BLOCAGE_MIN = 5, 15


def compte_bloque(user_id) -> bool:
    """Vrai après 5 échecs en 15 minutes depuis la dernière connexion réussie."""
    return lire_un("""SELECT count(*) AS n FROM audit_log WHERE user_id = %s AND action = 'ECHEC_CONNEXION'
                      AND created_at > now() - make_interval(mins => %s)
                      AND id > COALESCE((SELECT max(id) FROM audit_log WHERE user_id = %s AND action = 'CONNEXION'), 0)""",
                   (user_id, BLOCAGE_MIN, user_id))["n"] >= MAX_ECHECS


@app.post("/api/connexion")
def connexion(data: Connexion, request: Request):
    user = lire_un("SELECT id, nom, email, role, active, password_hash FROM users WHERE email = %s",
                   (data.email.strip().lower(),))
    if user and compte_bloque(user["id"]):
        raise HTTPException(429, f"Trop de tentatives. Réessayez dans {BLOCAGE_MIN} minutes.")
    try:
        password_ok = bool(user) and bcrypt.checkpw(data.mot_de_passe.encode(), user["password_hash"].encode())
    except ValueError:
        password_ok = False
    if not password_ok:
        if user:
            with curseur() as cur:
                cur.execute("INSERT INTO audit_log (user_id, action, target) VALUES (%s, 'ECHEC_CONNEXION', 'boutique')",
                            (user["id"],))
        raise HTTPException(401, "E-mail ou mot de passe incorrect.")
    if not user["active"]:
        raise HTTPException(403, "Ce compte est désactivé.")
    if user["role"] != "CLIENT":
        raise HTTPException(403, "Ce compte est un compte interne : utilisez l'espace pro (port 8501).")
    request.session["uid"] = user["id"]
    with curseur() as cur:
        cur.execute("INSERT INTO audit_log (user_id, action, target) VALUES (%s, 'CONNEXION', 'boutique')",
                    (user["id"],))
    return public(user)


@app.post("/api/deconnexion")
def deconnexion(request: Request):
    request.session.pop("uid", None)
    return {"ok": True}


@app.get("/api/moi")
def moi(request: Request):
    user = utilisateur(request, obligatoire=False)
    return public(user) if user else None


# ---------------------------------------------------------------------------
# Catalogue de départ : chaque produit est ajouté s'il n'existe pas encore (par son nom)
# ---------------------------------------------------------------------------
U = "https://images.unsplash.com/photo-"  # photos libres de droits (licence Unsplash)
CATALOGUE = [
    ("Smartphone Nova X", "Écran 6,5 pouces, 128 Go, double SIM", U + "1640936343842-268f9d87e764", 249900, "Électronique"),
    ("Écouteurs sans fil Pulse", "Réduction de bruit active, 24 h d'autonomie", U + "1505740420928-5e560c06d30e", 59900, "Électronique"),
    ("Montre connectée Fit 2", "Cardio, GPS, étanche jusqu'à 50 m", U + "1579586337278-3befd40fd17a", 89900, "Électronique"),
    ("Ordinateur portable Lite 14", "Intel i5, 16 Go de RAM, SSD 512 Go", U + "1496181133206-80ce9b88a853", 699900, "Électronique"),
    ("Appareil photo Snap 24", "Capteur 24 Mpx, vidéo 4K", U + "1516035069371-29a1b244cc32", 459900, "Électronique"),
    ("Manette sans fil Pro", "Bluetooth, compatible PC et mobile", U + "1768166210760-9c9a4299c436", 49900, "Électronique"),
    ("Veste en jean", "Coupe droite, coton biologique", U + "1543076447-215ad9ba6923", 39900, "Mode"),
    ("Baskets City Run", "Semelle légère, tailles 36 à 46", U + "1544441892-794166f1e3be", 54900, "Mode"),
    ("Sac à dos Urban", "Compartiment pour ordinateur 15 pouces", U + "1553062407-98eeb64c6a62", 29900, "Mode"),
    ("Lunettes de soleil Riviera", "Verres polarisés UV400", U + "1511499767150-a48a237f0083", 24900, "Mode"),
    ("Casquette Atlas", "Coton, taille ajustable", U + "1588850561407-ed78c282e89b", 12900, "Mode"),
    ("Cafetière expresso", "15 bars, réservoir de 1,2 L", U + "1620807773206-49c1f2957417", 119900, "Maison"),
    ("Lampe de bureau LED", "Bras articulé, 3 intensités", U + "1519219788971-8d9797e0928e", 19900, "Maison"),
    ("Set de 4 coussins", "Housses en lin lavables", U + "1553114552-c4ece3a33c93", 24900, "Maison"),
    ("Plante d'intérieur Monstera", "Pot en terre cuite inclus", U + "1762755647813-017e128a4ba0", 22900, "Maison"),
    ("Coffret soin visage", "Sérum, crème et nettoyant", U + "1608571423902-eed4a5ad8108", 34900, "Beauté"),
    ("Parfum Ambre 50 ml", "Eau de parfum, notes boisées", U + "1761659760494-32b921a2449f", 44900, "Beauté"),
    ("Rouge à lèvres Velours", "Tenue 12 h, fini mat", U + "1625093742435-6fa192b6fb10", 9900, "Beauté"),
    ("Tapis de yoga", "Antidérapant, 6 mm, avec 2 briques", U + "1646239646963-b0b9be56d6b5", 17900, "Sport"),
    ("Haltères réglables 2 × 10 kg", "Revêtement néoprène", U + "1638536532686-d610adfc8e5c", 64900, "Sport"),
    ("Ballon de football", "Taille 5, cousu main", U + "1575361204480-aadea25e6e68", 14900, "Sport"),
    ("Vélo de ville Medina", "7 vitesses, cadre aluminium", U + "1606310241970-4858d5d08f6b", 289900, "Sport"),
    ("Gourde isotherme 750 ml", "Acier inoxydable, garde au frais 24 h", U + "1625708458528-802ec79b1ed8", 8900, "Sport"),
    ("Raquette de tennis Ace", "Cordage inclus, 280 g", U + "1622163642998-1ea32b0bbc67", 69900, "Sport"),
]


@app.on_event("startup")
def initialiser_catalogue():
    try:
        with curseur() as cur:
            for nom, desc, photo, prix, cat in CATALOGUE:
                cur.execute(
                    "INSERT INTO products (nom, description, image_url, prix_cents, categorie) "
                    "SELECT %s, %s, %s, %s, %s WHERE NOT EXISTS (SELECT 1 FROM products WHERE nom = %s)",
                    (nom, desc, photo, prix, cat, nom))
                # Remplace les anciennes icônes par la photo (une image choisie par l'admin est conservée)
                cur.execute(
                    "UPDATE products SET image_url = %s, description = %s "
                    "WHERE nom = %s AND (image_url IS NULL OR image_url NOT LIKE 'http%%')",
                    (photo, desc, nom))
    except Exception as e:  # la base n'est peut-être pas encore prête : on réessaiera au prochain démarrage
        print("Catalogue non initialisé :", type(e).__name__)


# ---------------------------------------------------------------------------
# Catalogue
# ---------------------------------------------------------------------------
@app.get("/api/produits")
def produits():
    return lire(
        """SELECT p.id, p.nom, p.description, p.image_url AS image, p.prix_cents, p.categorie,
                  COALESCE(v.ventes, 0) AS ventes,
                  p.id > (SELECT MAX(id) - 6 FROM products) AS nouveau  -- les 6 derniers produits ajoutés
           FROM products p
           LEFT JOIN (SELECT l.product_id, SUM(l.quantite) AS ventes
                      FROM order_lines l JOIN orders o ON o.id = l.order_id AND o.statut = 'PAYEE'
                      GROUP BY l.product_id) v ON v.product_id = p.id
           WHERE p.active ORDER BY p.categorie, p.prix_cents"""
    )


class Evenement(BaseModel):
    type: str
    product_id: int | None = None
    quantite: int = Field(default=1, ge=1, le=20)


@app.post("/api/evenement")
def evenement(data: Evenement, request: Request):
    if data.type not in ("page_view", "product_view", "add_to_cart", "remove_from_cart"):
        raise HTTPException(400, "Type d'événement inconnu.")
    user = utilisateur(request, obligatoire=False)
    produit = None
    if data.product_id:
        produit = lire_un("SELECT id, prix_cents, categorie FROM products WHERE id = %s", (data.product_id,))
    publier(request, data.type, customer_id=user["id"] if user else None,
            product_id=produit["id"] if produit else None,
            category=produit["categorie"] if produit else None,
            amount=produit["prix_cents"] if produit else None,
            qty=data.quantite, city=user["city"] if user else None)
    return {"ok": True}


# ---------------------------------------------------------------------------
# Commandes et paiement
# ---------------------------------------------------------------------------
class Ligne(BaseModel):
    product_id: int
    quantite: int = Field(ge=1, le=20)


Moyen = Literal["carte", "paiement_livraison", "portefeuille"]


class NouvelleCommande(BaseModel):
    lignes: list[Ligne] = Field(min_length=1, max_length=50)
    ville: str | None = Field(default=None, max_length=60)
    moyen_paiement: Moyen = "carte"


class Paiement(BaseModel):
    refus_banque: bool = False
    moyen_paiement: Moyen | None = None


def _categorie_principale(cur, order_id):
    cur.execute("""SELECT p.categorie FROM order_lines l JOIN products p ON p.id = l.product_id
                   WHERE l.order_id = %s ORDER BY l.quantite * l.prix_unitaire_cents DESC LIMIT 1""", (order_id,))
    ligne = cur.fetchone()
    return ligne["categorie"] if ligne else None


@app.post("/api/commandes")
def creer_commande(data: NouvelleCommande, request: Request):
    user = utilisateur(request)
    quantites = {}
    for l in data.lignes:
        quantites[l.product_id] = quantites.get(l.product_id, 0) + l.quantite
    with curseur() as cur:
        # Les prix viennent de la base, jamais du navigateur
        cur.execute("SELECT id, prix_cents FROM products WHERE active AND id = ANY(%s)", (list(quantites),))
        prix = {p["id"]: p["prix_cents"] for p in cur.fetchall()}
        if len(prix) != len(quantites):
            raise HTTPException(409, "Un produit du panier n'est plus disponible.")
        total = sum(prix[pid] * q for pid, q in quantites.items())
        sid = request.session.setdefault("sid", f"s-{uuid.uuid4().hex[:12]}")
        ville = (data.ville or "").strip() or user["city"]
        cur.execute("INSERT INTO orders (customer_id, total_cents, session_id, city, payment_method) "
                    "VALUES (%s, %s, %s, %s, %s) RETURNING id",
                    (user["id"], total, "ELAN-" + sid, ville, data.moyen_paiement))
        order_id = cur.fetchone()["id"]
        for pid, q in quantites.items():
            cur.execute("INSERT INTO order_lines (order_id, product_id, quantite, prix_unitaire_cents) "
                        "VALUES (%s, %s, %s, %s)", (order_id, pid, q, prix[pid]))
        if ville != user["city"]:
            cur.execute("UPDATE users SET city = %s WHERE id = %s", (ville, user["id"]))
        categorie = _categorie_principale(cur, order_id)
    publier(request, "order_created", customer_id=user["id"], order_id=order_id, category=categorie, amount=total,
            city=ville, payment_method=data.moyen_paiement)
    return {"id": order_id, "total_cents": total}


@app.post("/api/commandes/{order_id}/payer")
def payer(order_id: int, data: Paiement, request: Request):
    user = utilisateur(request)
    with curseur() as cur:
        cur.execute("SELECT id, total_cents, statut, city, payment_method FROM orders "
                    "WHERE id = %s AND customer_id = %s FOR UPDATE",
                    (order_id, user["id"]))
        commande = cur.fetchone()
        if not commande:
            raise HTTPException(404, "Commande introuvable.")
        if commande["statut"] != "EN_ATTENTE":
            raise HTTPException(409, "Cette commande n'est plus en attente de paiement.")
        statut = "ECHOUE" if data.refus_banque else "REUSSI"
        moyen = data.moyen_paiement or commande["payment_method"] or "carte"
        if moyen != commande["payment_method"]:
            cur.execute("UPDATE orders SET payment_method = %s WHERE id = %s", (moyen, order_id))
        cur.execute("INSERT INTO payments (order_id, statut, montant_cents) VALUES (%s, %s, %s)",
                    (order_id, statut, commande["total_cents"]))
        if statut == "REUSSI":
            cur.execute("UPDATE orders SET statut = 'PAYEE' WHERE id = %s", (order_id,))
        categorie = _categorie_principale(cur, order_id)
    publier(request, "payment_succeeded" if statut == "REUSSI" else "payment_failed", customer_id=user["id"],
            order_id=order_id, category=categorie, amount=commande["total_cents"],
            city=commande["city"], payment_method=moyen)
    if statut == "ECHOUE":
        raise HTTPException(402, "Paiement refusé par la banque. Vérifiez votre carte ou réessayez.")
    return {"id": order_id, "statut": "PAYEE"}


@app.post("/api/commandes/{order_id}/annuler")
def annuler(order_id: int, request: Request):
    user = utilisateur(request)
    with curseur() as cur:
        cur.execute("UPDATE orders SET statut = 'ANNULEE' WHERE id = %s AND customer_id = %s "
                    "AND statut = 'EN_ATTENTE' RETURNING id", (order_id, user["id"]))
        if not cur.fetchone():
            raise HTTPException(409, "Cette commande ne peut plus être annulée.")
    return {"id": order_id, "statut": "ANNULEE"}


@app.get("/api/commandes")
def mes_commandes(request: Request):
    user = utilisateur(request)
    commandes = lire(
        """SELECT o.id, o.statut, o.total_cents, o.created_at,
                  (SELECT COUNT(*) FROM payments pa WHERE pa.order_id = o.id AND pa.statut = 'ECHOUE') AS echecs
           FROM orders o WHERE o.customer_id = %s ORDER BY o.created_at DESC""", (user["id"],))
    if commandes:
        lignes = lire(
            """SELECT l.order_id, l.quantite, l.prix_unitaire_cents, p.id AS product_id, p.nom,
                      p.image_url AS image, p.categorie
               FROM order_lines l JOIN products p ON p.id = l.product_id
               WHERE l.order_id = ANY(%s) ORDER BY p.nom""", ([c["id"] for c in commandes],))
        for c in commandes:
            c["lignes"] = [l for l in lignes if l["order_id"] == c["id"]]
            c["created_at"] = c["created_at"].isoformat()
    return commandes


# ---------------------------------------------------------------------------
# Site Web
# ---------------------------------------------------------------------------
app.mount("/static", StaticFiles(directory=ICI / "static"), name="static")


@app.get("/")
def accueil(request: Request):
    # Le canal est fixé à l'arrivée ; une nouvelle campagne utm_* le remplace.
    if "canal" not in request.session or any(k.startswith("utm_") for k in request.query_params):
        request.session["canal"] = canal(request)
    return FileResponse(ICI / "static" / "index.html")


@app.get("/api/sante")
def sante():
    lire_un("SELECT 1 AS ok")
    return {"ok": True}
