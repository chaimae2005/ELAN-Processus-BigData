"""Historique réaliste utilisant les produits et les tables de la boutique ÉLAN.

python -m generator.commerce_history --days 10 --sessions-per-day 200
Les ventes simulées traversent le CDC, les événements traversent Kafka.
"""
import argparse
import datetime as dt
import json
import os
import random

import psycopg2
from generator.generator import Shop, iso, kafka_producer, materialize, sessions_for_day, simulate_session


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--days", type=int, default=10)
    ap.add_argument("--sessions-per-day", type=int, default=200)
    ap.add_argument("--customers", type=int, default=200)
    ap.add_argument("--seed", type=int, default=2026)
    args = ap.parse_args()
    rng = random.Random(args.seed)
    conn = psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"), dbname="elan_commerce",
                            user="commerce_app", password=os.environ["APP_DB_PASSWORD"])
    cur = conn.cursor()
    for i in range(args.customers):
        cur.execute("""INSERT INTO users(nom,email,password_hash,role,active,city,consent_marketing)
            VALUES (%s,%s,'!','CLIENT',false,%s,%s) ON CONFLICT (email) DO NOTHING""",
                    (f"Client synthétique {i+1}", f"bigdata.demo{i+1}@elan.invalid",
                     rng.choice(["Casablanca", "Rabat", "Tanger", "Marrakech"]), rng.random() < 0.4))
    cur.execute("SELECT id,nom,categorie,prix_cents FROM products WHERE active ORDER BY id")
    products = [(f"ELAN-p-{pid}", name, cat, cents / 100) for pid, name, cat, cents in cur.fetchall()]
    if not products:
        raise RuntimeError("Le catalogue de la boutique doit être initialisé avant l'historique.")
    cur.execute("SELECT id,city FROM users WHERE email LIKE 'bigdata.demo%%@elan.invalid' ORDER BY id")
    customers = [(-uid, city, rng.gauss(0, 0.55)) for uid, city in cur.fetchall()]
    conn.commit()
    shop, producer = Shop(rng, products, customers), kafka_producer()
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
