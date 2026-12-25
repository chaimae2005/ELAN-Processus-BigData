"""Trafic en direct sur la boutique ÉLAN : la dimension temps réel de la démonstration.

python -m generator.commerce_live --minutes 30 --sessions-par-minute 30
python -m generator.commerce_live --minutes 6 --scenario AL-01      (pic d'échecs de paiement)

Les clics partent dans Kafka (ecom.events). Les commandes et les paiements sont écrits dans PostgreSQL
comme le fait la boutique : création EN_ATTENTE, tentative de paiement, puis passage à PAYEE. Debezium
capture donc de vrais INSERT et UPDATE.
"""
import argparse
import datetime as dt
import heapq
import itertools
import json
import random
import time

from generator.commerce_history import connect, load_commerce_shop
from generator.generator import SCENARIOS, UTC, iso, kafka_producer, materialize, simulate_session


class Checkout:
    """Écrit la commande puis le paiement, une seule fois, même si l'événement Kafka est dupliqué."""

    def __init__(self, conn, rng, customers):
        self.conn, self.rng, self.customers = conn, rng, customers
        self.order_ids, self.paid = {}, set()

    def apply(self, event, order, sid):
        """Renvoie l'identifiant de commande de la boutique, à reporter dans l'événement."""
        key = order["id"]
        with self.conn, self.conn.cursor() as cur:
            if event["event_type"] == "order_created" and key not in self.order_ids:
                uid = -order["user_id"] if order["user_id"] else -self.rng.choice(self.customers)[0]
                cur.execute("""INSERT INTO orders(customer_id,total_cents,session_id,payment_method,city)
                    VALUES (%s,%s,%s,%s,%s) RETURNING id""",
                            (uid, round(order["total"] * 100), sid, order["payment_method"], order["city"]))
                self.order_ids[key] = cur.fetchone()[0]
                for pid, _name, _cat, qty, price in order["lines"]:
                    cur.execute("""INSERT INTO order_lines(order_id,product_id,quantite,prix_unitaire_cents)
                        VALUES (%s,%s,%s,%s)""",
                                (self.order_ids[key], int(pid.removeprefix("ELAN-p-")), qty, round(price * 100)))
            elif event["event_type"] in ("payment_succeeded", "payment_failed") and key not in self.paid:
                ok = event["event_type"] == "payment_succeeded"
                cur.execute("INSERT INTO payments(order_id,statut,montant_cents) VALUES (%s,%s,%s)",
                            (self.order_ids[key], "REUSSI" if ok else "ECHOUE", round(order["total"] * 100)))
                if ok:
                    cur.execute("UPDATE orders SET statut='PAYEE' WHERE id=%s", (self.order_ids[key],))
                self.paid.add(key)
        return f"ELAN-o-{self.order_ids[key]}"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--sessions-par-minute", type=float, default=30)
    ap.add_argument("--scenario", choices=[k for k in SCENARIOS if k], default=None)
    ap.add_argument("--vitesse", type=float, default=6.0, help="accélération du temps à l'intérieur d'une session")
    args = ap.parse_args()
    if args.sessions_par_minute <= 0 or args.vitesse <= 0:
        ap.error("--sessions-par-minute et --vitesse doivent être positifs")
    rng, conn, producer = random.Random(), connect(), kafka_producer()
    shop = load_commerce_shop(conn, rng, 200)
    checkout = Checkout(conn, rng, shop.customers)
    rate = args.sessions_par_minute * SCENARIOS[args.scenario][0] / 60
    heap, tie = [], itertools.count()
    begin = time.time()
    end, next_session, next_log, sent = begin + args.minutes * 60, begin, begin + 15, 0
    print(f"Trafic en direct pendant {args.minutes:g} min, {rate * 60:.0f} sessions/min, "
          f"scénario {args.scenario or 'normal'}. Ctrl+C pour arrêter.", flush=True)
    try:
        while time.time() < end or heap:   # à la fin, les sessions commencées se terminent
            now = time.time()
            while next_session <= now and next_session < end:
                start = dt.datetime.now(UTC)
                events, order = simulate_session(shop, rng, start, args.scenario)
                sid = "ELAN-" + events[0][1]["session_id"]
                for offset, event in materialize(rng, start, events):
                    heapq.heappush(heap, (now + offset / args.vitesse, next(tie), event, order, sid))
                next_session += rng.expovariate(rate)
            while heap and heap[0][0] <= now:
                _, _, event, order, sid = heapq.heappop(heap)
                event = {**event, "producer": "commerce-generator"}
                if event["event_ts"] != "pas-une-date":
                    event["event_ts"] = iso(dt.datetime.now(UTC))
                if event.get("session_id") is not None:
                    event["session_id"] = sid
                if order and event.get("order_id"):
                    event["order_id"] = checkout.apply(event, order, sid)
                producer.produce("ecom.events", key=sid, value=json.dumps(event, ensure_ascii=False))
                sent += 1
            producer.poll(0)
            if now >= next_log:
                print(f"{sent} événements, {len(checkout.order_ids)} commandes, {len(checkout.paid)} paiements tentés",
                      flush=True)
                next_log = now + 15
            time.sleep(0.1)
    except KeyboardInterrupt:
        print("Arrêt demandé.", flush=True)
    finally:
        producer.flush(30)
        conn.close()
    print(f"Terminé : {sent} événements, {len(checkout.order_ids)} commandes.", flush=True)


if __name__ == "__main__":
    main()
