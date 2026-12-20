"""Création et paiement des commandes de la mini-boutique."""

import psycopg2.extras

import db
from evenements import publier, session_id


def creer_commande(user_id: int, panier: dict):
    """panier = {product_id: quantite}. Les prix sont relus en base (jamais ceux du navigateur)."""
    if not panier:
        return None, "Le panier est vide."
    with db.connexion() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            "SELECT id, prix_cents, categorie FROM products WHERE active AND id = ANY(%s)",
            (list(panier.keys()),),
        )
        produits = {p["id"]: p for p in cur.fetchall()}
        if len(produits) != len(panier):
            return None, "Un produit du panier n'est plus disponible."
        total = sum(produits[pid]["prix_cents"] * q for pid, q in panier.items())
        cur.execute(
            "INSERT INTO orders (customer_id, total_cents, session_id) VALUES (%s, %s, %s) RETURNING id",
            (user_id, total, "ELAN-" + session_id()),
        )
        order_id = cur.fetchone()["id"]
        for pid, q in panier.items():
            cur.execute(
                "INSERT INTO order_lines (order_id, product_id, quantite, prix_unitaire_cents) VALUES (%s,%s,%s,%s)",
                (order_id, pid, q, produits[pid]["prix_cents"]),
            )
    categorie = max(panier, key=lambda pid: produits[pid]["prix_cents"] * panier[pid])
    publier("order_created", customer_id=user_id, order_id=order_id,
            category=produits[categorie]["categorie"], amount=total)
    return order_id, None


def payer(order_id: int, user_id: int, refus_banque: bool = False):
    """Simule le paiement. Renvoie (True, message) si payé, (False, message) sinon."""
    commande = db.lire_un(
        "SELECT o.id, o.total_cents, o.statut, "
        "(SELECT p.categorie FROM order_lines l JOIN products p ON p.id = l.product_id "
        " WHERE l.order_id = o.id ORDER BY l.quantite * l.prix_unitaire_cents DESC LIMIT 1) AS categorie "
        "FROM orders o WHERE o.id = %s AND o.customer_id = %s",
        (order_id, user_id),
    )
    if not commande:
        return False, "Commande introuvable."
    if commande["statut"] != "EN_ATTENTE":
        return False, "Cette commande n'est plus en attente de paiement."
    if refus_banque:
        db.ecrire("INSERT INTO payments (order_id, statut, montant_cents) VALUES (%s, 'ECHOUE', %s)",
                  (order_id, commande["total_cents"]))
        publier("payment_failed", customer_id=user_id, order_id=order_id,
                category=commande["categorie"], amount=commande["total_cents"])
        return False, "Paiement refusé par la banque. Vous pouvez réessayer."
    with db.connexion() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO payments (order_id, statut, montant_cents) VALUES (%s, 'REUSSI', %s)",
                    (order_id, commande["total_cents"]))
        cur.execute("UPDATE orders SET statut = 'PAYEE' WHERE id = %s", (order_id,))
    publier("payment_succeeded", customer_id=user_id, order_id=order_id,
            category=commande["categorie"], amount=commande["total_cents"])
    return True, "Paiement accepté. Merci pour votre commande !"


def annuler(order_id: int, user_id: int):
    db.ecrire("UPDATE orders SET statut = 'ANNULEE' WHERE id = %s AND customer_id = %s AND statut = 'EN_ATTENTE'",
              (order_id, user_id))
