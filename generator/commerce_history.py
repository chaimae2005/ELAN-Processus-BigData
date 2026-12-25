"""Historique réaliste utilisant les produits et les tables de la boutique ÉLAN.

python -m generator.commerce_history --days 30 --sessions-per-day 1000
Les ventes simulées traversent le CDC, les événements traversent Kafka.
"""
import argparse
import datetime as dt
import json
import os
import random

import psycopg2
from generator.generator import CITIES, Shop, kafka_producer, materialize, sessions_for_day, simulate_session, wchoice


def connect():
    return psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"), dbname="elan_commerce",
                            user="commerce_app", password=os.environ["APP_DB_PASSWORD"])


def load_commerce_shop(conn, rng, n_customers):
    """Catalogue réel de la boutique et clients synthétiques (créés s'ils manquent)."""
    cur = conn.cursor()
    for i in range(n_customers):
        cur.execute("""INSERT INTO users(nom,email,password_hash,role,active,city,birth_year,consent_marketing)
            VALUES (%s,%s,'!','CLIENT',false,%s,%s,%s) ON CONFLICT (email) DO NOTHING""",
                    (f"Client synthétique {i+1}", f"bigdata.demo{i+1}@elan.invalid",
                     wchoice(rng, CITIES), rng.randint(1960, 2006), rng.random() < 0.4))
    cur.execute("SELECT id,nom,categorie,prix_cents FROM products WHERE active ORDER BY id")
    products = [(f"ELAN-p-{pid}", name, cat, cents / 100) for pid, name, cat, cents in cur.fetchall()]
    if not products:
        raise RuntimeError("Le catalogue de la boutique doit être initialisé d'abord (lancer la plateforme).")
    # Un client dont l'effacement est demandé ou traité ne doit plus rien acheter.
    cur.execute("""SELECT id,city FROM users u WHERE email LIKE 'bigdata.demo%%@elan.invalid' AND deleted_at IS NULL
        AND NOT EXISTS (SELECT 1 FROM rgpd_requests r WHERE r.user_id=u.id) ORDER BY id""")
    # La fidélité dépend de l'identifiant : un client garde le même comportement d'une exécution à l'autre.
    customers = [(-uid, city, random.Random(uid).gauss(0, 0.55)) for uid, city in cur.fetchall()]
    conn.commit()
    cur.close()
    return Shop(rng, products, customers)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--sessions-per-day", type=int, default=1000)
    ap.add_argument("--customers", type=int, default=0,
                    help="0 = calculé selon le volume (environ 20 sessions par client)")
    ap.add_argument("--seed", type=int, default=2026)
    ap.add_argument("--force", action="store_true", help="ajoute un historique même s'il en existe déjà un")
    args = ap.parse_args()
    if args.customers <= 0:
        args.customers = max(200, args.days * args.sessions_per_day // 20)
    rng = random.Random(args.seed)
    conn = connect()
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM orders WHERE session_id LIKE 'ELAN-S-%%' AND created_at < now()-interval '1 day'")
    existing = cur.fetchone()[0]
    if existing and not args.force:
        print(f"Historique déjà présent ({existing} commandes) : rien n'a été ajouté, pour ne pas doubler les ventes.")
        return
    conn.commit()
    shop = load_commerce_shop(conn, rng, args.customers)
    customers = shop.customers
    producer = kafka_producer()
    today, total, orders = dt.datetime.now(dt.timezone.utc).date(), 0, 0
    # Inclut le jour courant pour peupler aussi le dashboard de démonstration.
    for d in range(args.days - 1, -1, -1):
        day = today - dt.timedelta(days=d)
        starts = sessions_for_day(rng, day, args.sessions_per_day)
        for start in starts:
            if start > dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=10):
                continue
            events, order = simulate_session(shop, rng, start)
            sid = "ELAN-" + events[0][1]["session_id"]
            order_id = None
            if order:
                when = start + dt.timedelta(seconds=order["offset_s"])
                uid = -order["user_id"] if order["user_id"] else -rng.choice(customers)[0]
                cur.execute("""INSERT INTO orders(customer_id,statut,total_cents,created_at,session_id,payment_method,city)
                    VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                            (uid, "PAYEE" if order["status"] == "payée" else "EN_ATTENTE",
                             round(order["total"] * 100), when, sid, order["payment_method"], order["city"]))
                order_id = cur.fetchone()[0]
                for pid, name, cat, qty, price in order["lines"]:
                    cur.execute("INSERT INTO order_lines(order_id,product_id,quantite,prix_unitaire_cents) VALUES (%s,%s,%s,%s)",
                                (order_id, int(pid.removeprefix("ELAN-p-")), qty, round(price * 100)))
                cur.execute("INSERT INTO payments(order_id,statut,montant_cents,created_at) VALUES (%s,%s,%s,%s)",
                            (order_id, "REUSSI" if order["status"] == "payée" else "ECHOUE", round(order["total"] * 100), when))
                orders += 1
            for offset, event in materialize(rng, start, events):
                event["producer"] = "commerce-generator"
                if event.get("session_id") is not None:
                    event["session_id"] = sid
                if event.get("order_id") and order_id:
                    event["order_id"] = f"ELAN-o-{order_id}"
                producer.produce("ecom.events", key=sid, value=json.dumps(event, ensure_ascii=False))
                total += 1
                producer.poll(0)
        conn.commit()
        producer.flush(30)
        print(f"{day} : {total} événements cumulés, {orders} commandes ELAN", flush=True)
    cur.close()
    conn.close()
    print(f"Terminé : {total} événements, {orders} commandes. Données synthétiques.", flush=True)


if __name__ == "__main__":
    main()
