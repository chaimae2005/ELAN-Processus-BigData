"""Générateur de données réalistes pour ELAN.

Modes :
  backfill  historique de N jours -> Kafka (ecom.events) + PostgreSQL (commandes, donc CDC Debezium)
  live      flux continu au débit réglé dans control.generator_settings (modifiable depuis l'appli),
            avec scénarios d'alerte AL-01..AL-04 et « volume insuffisant »
  file      jeu de données hors ligne au format des messages Kafka (JSONL), sans Kafka ni PostgreSQL

Le comportement d'achat dépend de variables observables (appareil, canal, fidélité, valeur du panier,
heure...) : c'est ce signal que le modèle Spark MLlib doit retrouver.
Anomalies injectées volontairement : ~1 % de doublons, ~0,3 % d'événements invalides, ~3 % de robots.
"""
from __future__ import annotations

import argparse
import datetime as dt
import heapq
import json
import math
import os
import random
import sys
import time
import uuid
from pathlib import Path

UTC = dt.timezone.utc
CITIES = [("Casablanca", 30), ("Rabat", 12), ("Marrakech", 10), ("Fès", 9), ("Tanger", 9), ("Agadir", 7),
          ("Meknès", 5), ("Oujda", 5), ("Kénitra", 5), ("Tétouan", 4), ("El Jadida", 4)]
FIRST = ["Sara", "Youssef", "Nadia", "Omar", "Imane", "Mehdi", "Salma", "Hamza", "Khadija", "Ayoub", "Meryem",
         "Anas", "Fatima-Zahra", "Reda", "Hiba", "Amine", "Zineb", "Othmane", "Kawtar", "Ilyas", "Houda", "Bilal"]
LAST = ["Bennani", "Amrani", "El Fassi", "Alaoui", "Tazi", "Berrada", "Idrissi", "Chraibi", "Benjelloun", "Lahlou",
        "Kettani", "Ouazzani", "Squalli", "Benkirane", "Filali", "Sefrioui", "Bouzidi", "Naciri", "Mansouri"]
DEVICES = [("mobile", 60), ("desktop", 32), ("tablet", 8)]
SOURCES = [("direct", 30), ("search", 28), ("social", 20), ("email", 10), ("ads", 12)]
PAYMENTS = [("carte", 55), ("paiement_livraison", 30), ("portefeuille", 15)]
BASE_FAIL = {"carte": 0.07, "portefeuille": 0.045, "paiement_livraison": 0.015}
HOUR_W = [2, 1, 1, 0.5, 0.5, 0.7, 1.5, 3, 4.5, 5.5, 6, 6.5, 7.5, 7, 6, 5.5, 5.5, 6, 6.5, 7.5, 8.5, 9, 7, 4]
DEFAULT_PRODUCTS = [
    ("p1", "Textile", 1890), ("p2", "Textile", 420), ("p3", "Maison", 760), ("p4", "Maison", 980),
    ("p5", "Beauté", 160), ("p6", "Beauté", 85), ("p7", "Épicerie", 95), ("p8", "Épicerie", 45),
    ("p9", "Textile", 690), ("p10", "Textile", 240), ("p11", "Maison", 1450), ("p12", "Maison", 180),
    ("p13", "Maison", 540), ("p14", "Beauté", 70), ("p15", "Beauté", 65), ("p16", "Beauté", 140),
    ("p17", "Épicerie", 120), ("p18", "Épicerie", 55), ("p19", "Épicerie", 160), ("p20", "Épicerie", 110),
]
SCENARIOS = {  # multiplicateur de sessions, bonus de logit d'achat, échecs de paiement ajoutés
    None: (1.0, 0.0, 0.0),
    "AL-01": (1.0, 0.0, 0.32),
    "AL-02": (0.3, -1.2, 0.0),
    "AL-03": (2.5, 1.6, 0.0),
    "AL-04": (1.6, -3.5, 0.0),
    "LOW": (0.02, 0.0, 0.0),
}


def wchoice(rng, pairs):
    return rng.choices([p[0] for p in pairs], weights=[p[1] for p in pairs])[0]


def iso(t: dt.datetime) -> str:
    return t.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Shop:
    """Catalogue + clients (chargés depuis PostgreSQL, ou synthétiques en mode file)."""

    def __init__(self, rng, products, customers):
        self.rng = rng
        self.products = products          # list of (id, name, category, price)
        self.by_cat = {}
        for p in products:
            self.by_cat.setdefault(p[2], []).append(p)
        self.customers = customers        # list of (id, city, loyalty)

    def customer(self):
        return self.rng.choice(self.customers) if self.customers else None


def simulate_session(shop: Shop, rng: random.Random, start: dt.datetime, scenario=None):
    """Renvoie (liste d'événements avec décalage en secondes, commande éventuelle)."""
    _, logit_bonus, fail_bonus = SCENARIOS.get(scenario, SCENARIOS[None])
    sid = "S-" + uuid.UUID(int=rng.getrandbits(128)).hex[:16]
    is_bot = rng.random() < 0.03
    if is_bot:
        device, source, cust = "bot", "crawler", None
    else:
        device, source = wchoice(rng, DEVICES), wchoice(rng, SOURCES)
        cust = shop.customer() if rng.random() < 0.7 else None
    city = cust[1] if cust else wchoice(rng, CITIES)
    loyalty = cust[2] if cust else -0.4
    base = {"session_id": sid, "user_id": cust[0] if cust else None, "device": device,
            "traffic_source": source, "city": city, "producer": "generator", "schema_version": 1}
    events, t = [], 0.0
    fav_cat = rng.choice(list(shop.by_cat))

    def add(etype, **kw):
        events.append((t, {**base, "event_id": str(uuid.UUID(int=rng.getrandbits(128))), "event_type": etype, **kw}))

    add("session_start", category=fav_cat)
    n_views = rng.randint(20, 60) if is_bot else max(1, int(rng.expovariate(1 / 4.5)) + 1)
    viewed = []
    for _ in range(n_views):
        t += rng.uniform(1, 3) if is_bot else rng.uniform(8, 75)
        cat = fav_cat if rng.random() < 0.65 else rng.choice(list(shop.by_cat))
        p = rng.choice(shop.by_cat[cat])
        viewed.append(p)
        add("page_view", product_id=p[0], category=p[2], price=float(p[3]))
    if is_bot:
        return events, None

    p_cart = 1 / (1 + math.exp(-(-1.1 + 0.18 * min(n_views, 10) + 0.6 * loyalty + 0.2 * (source == "email"))))
    cart = {}
    if rng.random() < p_cart:
        for p in rng.sample(viewed, k=min(len(viewed), 1 + int(rng.expovariate(1.2)))):
            qty = 1 if p[3] > 300 else rng.choice([1, 1, 1, 2, 2, 3])
            t += rng.uniform(5, 40)
            cart[p[0]] = (p, cart.get(p[0], (p, 0))[1] + qty)
            add("add_to_cart", product_id=p[0], category=p[2], price=float(p[3]), qty=qty)
        removes = 0
        if len(cart) > 1 and rng.random() < 0.18:
            pid = rng.choice(list(cart))
            p, q = cart.pop(pid)
            removes = 1
            t += rng.uniform(5, 30)
            add("remove_from_cart", product_id=pid, category=p[2], price=float(p[3]), qty=q)
    if not cart:
        return events, None

    value = sum(p[3] * q for p, q in cart.values())
    hour = (start + dt.timedelta(seconds=t)).hour
    logit = (-0.35 + 1.5 * loyalty + 0.45 * (device == "desktop") - 0.35 * (device == "mobile")
             + 0.7 * (source == "email") + 0.3 * (source == "direct") - 0.5 * (source == "social")
             - 0.25 * (source == "ads") + 0.08 * min(n_views, 12) - 0.55 * math.log(max(value, 30) / 300)
             - 0.9 * removes + 0.3 * (19 <= hour <= 23) - 0.4 * (1 <= hour <= 6) + 0.35 * (cust is not None)
             + logit_bonus + rng.gauss(0, 0.35))
    if rng.random() >= 1 / (1 + math.exp(-logit)):
        return events, None   # abandon de panier

    main_cat = max(cart.values(), key=lambda x: x[0][3] * x[1])[0][2]
    method = wchoice(rng, PAYMENTS)
    order_id = "CMD-G" + uuid.UUID(int=rng.getrandbits(128)).hex[:12].upper()
    value = round(value, 2)
    t += rng.uniform(20, 90)
    add("order_created", order_id=order_id, amount=value, category=main_cat, payment_method=method)
    fail_p = min(0.9, BASE_FAIL[method] + 0.04 * (value > 1500) + fail_bonus)
    ok = rng.random() >= fail_p
    t += rng.uniform(5, 40)
    add("payment_succeeded" if ok else "payment_failed", order_id=order_id, amount=value,
        category=main_cat, payment_method=method)
    order = {"id": order_id, "user_id": cust[0] if cust else None, "session_id": sid, "payment_method": method,
             "city": city, "total": value, "status": "payée" if ok else "paiement refusé",
             "lines": [(p[0], p[1], p[2], q, float(p[3])) for p, q in cart.values()], "offset_s": t}
    return events, order


def corrupt(rng, ev: dict) -> dict:
    ev = dict(ev)
    kind = rng.randrange(4)
    if kind == 0:
        ev["price"] = -abs(ev.get("price") or 10.0)
    elif kind == 1:
        ev["event_type"] = "pageview"
    elif kind == 2:
        ev["session_id"] = None
    else:
        ev["event_ts"] = "pas-une-date"
    return ev


def materialize(rng, start, events):
    """Ajoute les horodatages, les doublons et les anomalies."""
    out = []
    for off, ev in events:
        ev = {**ev, "event_ts": iso(start + dt.timedelta(seconds=off))}
        # Les anomalies touchent la navigation : un paiement perdu ferait diverger le CA des
        # événements (KPI) et celui des commandes (cube), alimentés par deux flux distincts.
        if rng.random() < 0.004 and not ev.get("order_id"):
            ev = corrupt(rng, ev)
        out.append((off, ev))
        if rng.random() < 0.01:
            out.append((off + rng.uniform(0.1, 3), ev))  # doublon (rejeu producteur)
    return out


def sessions_for_day(rng, day: dt.date, per_day: int) -> list[dt.datetime]:
    factor = 1.15 if day.weekday() >= 4 else 1.0
    n = int(per_day * factor * rng.uniform(0.85, 1.15))
    hours = rng.choices(range(24), weights=HOUR_W, k=n)
    base = dt.datetime(day.year, day.month, day.day, tzinfo=UTC)
    return sorted(base + dt.timedelta(hours=h, seconds=rng.uniform(0, 3600)) for h in hours)


# ----------------------------------------------------------------------------- connecteurs
def pg_connect():
    import psycopg2

    return psycopg2.connect(host=os.environ.get("PG_HOST", "localhost"), port=int(os.environ.get("PG_PORT", 5432)),
                            dbname="ecommerce", user="spark_writer",
                            password=os.environ.get("SPARK_DB_PASSWORD", "spark"))


def kafka_producer():
    from confluent_kafka import Producer

    return Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
                     "linger.ms": 50, "compression.type": "lz4", "queue.buffering.max.messages": 500000})


def load_shop(conn, rng, n_customers: int) -> Shop:
    import psycopg2.extras

    cur = conn.cursor()
    cur.execute("SELECT id, name, category, price::float FROM app.products WHERE active")
    products = cur.fetchall()
    cur.execute("SELECT count(*) FROM app.users WHERE role='Client'")
    if cur.fetchone()[0] < n_customers // 2:
        rows = []
        for i in range(n_customers):
            fn, ln = rng.choice(FIRST), rng.choice(LAST)
            email = f"{fn}.{ln}.{i}@exemple.ma".lower().replace(" ", "").replace("-", "")
            created = dt.datetime.now(UTC) - dt.timedelta(days=rng.randint(60, 900))
            consent = rng.random() < 0.45
            rows.append((f"{fn} {ln}", email, "!", "Client", wchoice(rng, CITIES), rng.randint(1960, 2006),
                         consent, created if consent else None, created))
        psycopg2.extras.execute_values(cur, """INSERT INTO app.users(full_name, email, password_hash, role, city,
               birth_year, consent_marketing, consent_at, created_at) VALUES %s ON CONFLICT (email) DO NOTHING""",
                                       rows, page_size=1000)
        conn.commit()
        print(f"{len(rows)} clients synthétiques créés", flush=True)
    cur.execute("SELECT id, coalesce(city,'Casablanca') FROM app.users WHERE role='Client' AND active AND deleted_at IS NULL")
    customers = [(uid, city, max(-1.0, min(1.0, random.Random(uid).gauss(0, 0.55)))) for uid, city in cur.fetchall()]
    return Shop(rng, products, customers)


def insert_orders(conn, orders, created_fn):
    import psycopg2.extras

    if not orders:
        return
    cur = conn.cursor()
    psycopg2.extras.execute_values(cur, """INSERT INTO app.orders(id, user_id, session_id, status, total,
        payment_method, city, created_at, updated_at) VALUES %s ON CONFLICT DO NOTHING""",
        [(o["id"], o["user_id"], o["session_id"], o["status"], o["total"], o["payment_method"], o["city"],
          created_fn(o), created_fn(o)) for o in orders], page_size=1000)
    psycopg2.extras.execute_values(cur, """INSERT INTO app.order_lines(order_id, product_id, name, category, qty,
        unit_price) VALUES %s ON CONFLICT DO NOTHING""",
        [(o["id"], *line) for o in orders for line in o["lines"]], page_size=2000)
    conn.commit()


# ----------------------------------------------------------------------------- modes
def run_backfill(args):
    rng = random.Random(args.seed)
    conn = pg_connect()
    shop = load_shop(conn, rng, args.customers)
    prod = kafka_producer()
    today = dt.datetime.now(UTC).date()
    total = 0
    for d in range(args.days, 0, -1):
        day = today - dt.timedelta(days=d)
        orders = []
        for start in sessions_for_day(rng, day, args.sessions_per_day):
            evs, order = simulate_session(shop, rng, start)
            for _, ev in materialize(rng, start, evs):
                prod.produce("ecom.events", key=ev.get("session_id") or "", value=json.dumps(ev, ensure_ascii=False))
                total += 1
                if total % 50000 == 0:
                    prod.poll(0)
            if order:
                order["_ts"] = start + dt.timedelta(seconds=order["offset_s"])
                orders.append(order)
        insert_orders(conn, orders, lambda o: o["_ts"])
        prod.flush()
        print(f"{day} : {len(orders)} commandes, {total:,} événements cumulés", flush=True)
    print(f"Historique terminé : {total:,} événements envoyés", flush=True)


def run_live(args):
    rng = random.Random()
    conn = pg_connect()
    shop = load_shop(conn, rng, args.customers)
    prod = kafka_producer()
    cur = conn.cursor()
    heap, seq, sent = [], 0, 0
    eps, scenario, next_read, next_session = args.eps, None, 0.0, time.time()
    pending_orders = {}
    while True:
        now = time.time()
        if now >= next_read:
            cur.execute("""UPDATE control.generator_settings SET scenario=NULL, scenario_until=NULL
                           WHERE id=1 AND scenario_until < now()""")
            cur.execute("UPDATE control.generator_settings SET last_heartbeat=now(), events_sent=events_sent+%s "
                        "WHERE id=1 RETURNING events_per_sec, scenario", (sent,))
            eps, scenario = cur.fetchone()
            conn.commit()
            sent, next_read = 0, now + 5
            if len(shop.customers) < 50:
                shop = load_shop(conn, rng, args.customers)
        mult = SCENARIOS.get(scenario, SCENARIOS[None])[0]
        session_rate = max(eps, 0) * mult / 8.0           # ~8 événements par session
        while session_rate > 0 and next_session <= now:
            start = dt.datetime.now(UTC)
            evs, order = simulate_session(shop, rng, start, scenario)
            for off, ev in materialize(rng, start, evs):
                seq += 1
                heapq.heappush(heap, (now + off / args.speed, seq, ev))
            if order:
                pending_orders[order["id"]] = order
            next_session += rng.expovariate(session_rate)
        if session_rate <= 0:
            next_session = now + 1
        while heap and heap[0][0] <= now:
            _, _, ev = heapq.heappop(heap)
            ev["event_ts"] = iso(dt.datetime.now(UTC)) if ev.get("event_ts") != "pas-une-date" else ev["event_ts"]
            prod.produce("ecom.events", key=ev.get("session_id") or "", value=json.dumps(ev, ensure_ascii=False))
            sent += 1
            o = pending_orders.get(ev.get("order_id"))
            if o and ev["event_type"] == "order_created":
                o2 = {**o, "status": "en attente de paiement"}
                insert_orders(conn, [o2], lambda _: dt.datetime.now(UTC))
            elif o and ev["event_type"] in ("payment_succeeded", "payment_failed"):
                cur.execute("UPDATE app.orders SET status=%s, updated_at=now() WHERE id=%s", (o["status"], o["id"]))
                conn.commit()
                pending_orders.pop(o["id"], None)
        prod.poll(0)
        time.sleep(0.05)


def debezium_msg(table, row, op, ts):
    return {"before": None, "after": row, "op": op, "ts_ms": int(ts.timestamp() * 1000), "source": {"table": table}}


def run_file(args):
    """Jeu de données hors ligne : messages au format Kafka (topic, partition, offset, timestamp, key, value)."""
    rng = random.Random(args.seed)
    products = [(pid, f"Produit {pid}", cat, price) for pid, cat, price in DEFAULT_PRODUCTS]
    customers = [(i, wchoice(rng, CITIES), max(-1.0, min(1.0, random.Random(i).gauss(0, 0.55))))
                 for i in range(1, args.customers + 1)]
    shop = Shop(rng, products, customers)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    offsets = {}
    today = dt.datetime.now(UTC).date()

    def emit(f, topic, key, value, ts):
        o = offsets.get(topic, 0)
        offsets[topic] = o + 1
        f.write(json.dumps({"topic": topic, "partition": 0, "offset": o, "timestamp": iso(ts), "key": key,
                            "value": json.dumps(value, ensure_ascii=False)}, ensure_ascii=False) + "\n")

    with open(out / "cdc_snapshot.jsonl", "w", encoding="utf-8") as f:
        t0 = dt.datetime.now(UTC) - dt.timedelta(days=args.days + 1)
        for pid, name, cat, price in products:
            emit(f, "pg.app.products", pid, debezium_msg("products", {"id": pid, "name": name, "category": cat,
                 "price": float(price), "active": True, "updated_at": iso(t0)}, "r", t0), t0)
        for uid, city, _ in customers:
            emit(f, "pg.app.users", str(uid), debezium_msg("users", {
                "id": uid, "full_name": f"{rng.choice(FIRST)} {rng.choice(LAST)}", "email": f"client{uid}@exemple.ma",
                "role": "Client", "active": True, "city": city, "birth_year": rng.randint(1960, 2006),
                "consent_marketing": rng.random() < 0.45, "created_at": iso(t0), "deleted_at": None}, "r", t0), t0)
    n = 0
    for d in range(args.days, 0, -1):
        day = today - dt.timedelta(days=d)
        with open(out / f"events_{day}.jsonl", "w", encoding="utf-8") as f:
            for start in sessions_for_day(rng, day, args.sessions_per_day):
                evs, order = simulate_session(shop, rng, start)
                for off, ev in materialize(rng, start, evs):
                    emit(f, "ecom.events", ev.get("session_id"), ev, start + dt.timedelta(seconds=off))
                    n += 1
                if order:
                    ts = start + dt.timedelta(seconds=order["offset_s"])
                    row = {k: order[k] for k in ("id", "user_id", "session_id", "status", "total", "payment_method", "city")}
                    row.update(created_at=iso(ts), updated_at=iso(ts))
                    emit(f, "pg.app.orders", order["id"], debezium_msg("orders", row, "c", ts), ts)
                    for pid, name, cat, qty, price in order["lines"]:
                        emit(f, "pg.app.order_lines", order["id"], debezium_msg("order_lines", {
                            "order_id": order["id"], "product_id": pid, "name": name, "category": cat,
                            "qty": qty, "unit_price": price}, "c", ts), ts)
    print(f"{n:,} événements écrits dans {out}")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["backfill", "live", "file"])
    ap.add_argument("--days", type=int, default=int(os.environ.get("BACKFILL_DAYS", 60)))
    ap.add_argument("--sessions-per-day", type=int, default=int(os.environ.get("BACKFILL_SESSIONS_PER_DAY", 6000)))
    ap.add_argument("--customers", type=int, default=5000)
    ap.add_argument("--eps", type=int, default=int(os.environ.get("GENERATOR_EPS", 12)))
    ap.add_argument("--speed", type=float, default=6.0, help="accélération du temps intra-session en mode live")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default="data/sample")
    args = ap.parse_args(argv)
    {"backfill": run_backfill, "live": run_live, "file": run_file}[args.mode](args)


if __name__ == "__main__":
    sys.exit(main())
