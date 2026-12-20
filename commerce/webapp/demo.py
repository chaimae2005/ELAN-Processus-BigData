"""Données de démonstration : historique de ventes, vague de commandes, pic d'échecs, alerte manuelle."""

import random
from datetime import datetime, timedelta, timezone

import db
from evenements import publier


def _produits():
    return db.lire("SELECT id, prix_cents, categorie FROM products WHERE active")


def _inserer(commandes):
    """commandes = liste de dicts {client, lignes:[(produit, qte)], quand, paiements:[(statut, delai_s)]}."""
    maintenant = datetime.now(timezone.utc)
    crees = []
    with db.connexion() as conn, conn.cursor() as cur:
        for c in commandes:
            total = sum(p["prix_cents"] * q for p, q in c["lignes"])
            payee = any(s == "REUSSI" for s, _ in c["paiements"])
            cur.execute("INSERT INTO orders (customer_id, statut, total_cents, created_at) "
                        "VALUES (%s, %s, %s, %s) RETURNING id",
                        (c["client"], "PAYEE" if payee else "EN_ATTENTE", total, c["quand"]))
            order_id = cur.fetchone()[0]
            for p, q in c["lignes"]:
                cur.execute("INSERT INTO order_lines VALUES (%s, %s, %s, %s)", (order_id, p["id"], q, p["prix_cents"]))
            for statut, delai in c["paiements"]:
                quand = min(c["quand"] + timedelta(seconds=delai), maintenant)
                cur.execute("INSERT INTO payments (order_id, statut, montant_cents, created_at) VALUES (%s,%s,%s,%s)",
                            (order_id, statut, total, quand))
            crees.append((order_id, c, total))
            cur.execute("UPDATE orders SET session_id=%s WHERE id=%s", (f"ELAN-demo-o-{order_id}", order_id))
    for order_id, c, total in crees:
        sid = f"demo-o-{order_id}"
        cat = c["lignes"][0][0]["categorie"]
        common = {"customer_id": c["client"], "session": sid, "category": cat}
        publier("session_start", **common, event_time=c["quand"]-timedelta(seconds=65))
        publier("page_view", **common, event_time=c["quand"]-timedelta(seconds=60))
        for p, q in c["lignes"]:
            publier("add_to_cart", customer_id=c["client"], session=sid, product_id=p["id"],
                    category=p["categorie"], amount=p["prix_cents"], qty=q,
                    event_time=c["quand"]-timedelta(seconds=30))
        publier("order_created", **common, order_id=order_id, amount=total, event_time=c["quand"])
        for statut, delay in c["paiements"]:
            publier("payment_succeeded" if statut == "REUSSI" else "payment_failed", **common,
                    order_id=order_id, amount=total, event_time=min(c["quand"]+timedelta(seconds=delay), maintenant))
    return crees


def _lignes(produits):
    choix = random.sample(produits, k=random.choice([1, 1, 1, 2, 2, 3]))
    return [(p, random.choice([1, 1, 1, 2])) for p in choix]


def historique(minutes=60, n=150):
    """Ventes passées publiées dans Kafka et capturées par le CDC, comme les achats de la boutique."""
    produits, clients = _produits(), db.clients_de_demo()
    maintenant = datetime.now(timezone.utc)
    commandes = []
    for _ in range(n):
        tirage = random.random()
        if tirage < 0.84:
            paiements = [("REUSSI", random.randint(5, 60))]
        elif tirage < 0.90:
            paiements = [("ECHOUE", random.randint(5, 30)), ("REUSSI", random.randint(40, 90))]
        elif tirage < 0.96:
            paiements = [("ECHOUE", random.randint(5, 30))]
        else:
            paiements = []
        commandes.append({"client": random.choice(clients), "lignes": _lignes(produits),
                          "quand": maintenant - timedelta(seconds=random.uniform(60, minutes * 60)),
                          "paiements": paiements})
    return len(_inserer(commandes))


def _maintenant(n, statut_paiement):
    produits, clients = _produits(), db.clients_de_demo()
    maintenant = datetime.now(timezone.utc)
    commandes = [{"client": random.choice(clients), "lignes": _lignes(produits),
                  "quand": maintenant - timedelta(seconds=random.uniform(0, 50)),
                  "paiements": [(statut_paiement(), random.randint(2, 8))]} for _ in range(n)]
    crees = _inserer(commandes)
    return len(crees)


def vague_de_commandes(n=40):
    """Pic de commandes maintenant (scénario de l'alerte AL-03)."""
    return _maintenant(n, lambda: "REUSSI" if random.random() < 0.9 else "ECHOUE")


def pic_echecs(n=25):
    """Beaucoup de paiements refusés maintenant (scénario de l'alerte AL-01)."""
    return _maintenant(n, lambda: "ECHOUE" if random.random() < 0.6 else "REUSSI")


VALEURS_DEMO = {"AL-01": 0.42, "AL-02": 0.48, "AL-03": 4.3, "AL-04": 0.009}


def alerte_manuelle(code):
    regle = db.lire_un("SELECT threshold, window_minutes FROM alert_rules WHERE code = %s", (code,))
    db.ecrire("INSERT INTO alerts (rule_code, window_start, observed_value, threshold) "
              "VALUES (%s, now() - make_interval(mins => %s), %s, %s)",
              (code, regle["window_minutes"], VALEURS_DEMO[code], regle["threshold"]))
