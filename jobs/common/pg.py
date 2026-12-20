"""Accès PostgreSQL côté driver (upserts temps réel, alertes, registre RGPD)."""
from __future__ import annotations

import contextlib

import psycopg2
import psycopg2.extras

from common import config


@contextlib.contextmanager
def connect():
    conn = psycopg2.connect(**config.PG)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def upsert_kpi_minute(rows: list[dict], table: str = "serving.kpi_minute") -> None:
    """Remplace les minutes recalculées : une reprise du même lot reste idempotente."""
    if not rows:
        return
    cols = ["window_start", "category", "vues", "paniers", "commandes", "payees", "echecs", "sessions", "ca", "logic_version"]
    values = [[r[c] for c in cols] for r in rows]
    adds = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols[2:9])
    sql = (f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
           f"ON CONFLICT (window_start, category) DO UPDATE SET {adds}, "
           f"logic_version = EXCLUDED.logic_version, updated_at = now()")
    with connect() as conn, conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, sql, values, page_size=500)


def record_health(query: str, batch_id: int, rows_in: int, valid: int, invalid: int, max_ts) -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO serving.stream_health(query_name, batch_id, rows_in, rows_valid, rows_invalid, max_event_ts, updated_at)
               VALUES (%s,%s,%s,%s,%s,%s, now())
               ON CONFLICT (query_name) DO UPDATE SET batch_id=EXCLUDED.batch_id, rows_in=EXCLUDED.rows_in,
                 rows_valid=EXCLUDED.rows_valid, rows_invalid=EXCLUDED.rows_invalid,
                 max_event_ts=GREATEST(serving.stream_health.max_event_ts, EXCLUDED.max_event_ts), updated_at=now()""",
            (query, batch_id, rows_in, valid, invalid, max_ts))


def publish_commerce_kpis(rows: list[dict], max_ts) -> None:
    """Alimente le contrat du dashboard ELAN, montants en centimes."""
    if not rows:
        return
    from decimal import Decimal
    import datetime as dt
    values = [(r["window_start"], r["window_start"] + dt.timedelta(minutes=1),
               "ALL" if r["category"] == "Toutes" else r["category"],
               int(Decimal(str(r["ca"])) * 100), r["commandes"], r["payees"],
               r["echecs"], r["sessions"], r["paniers"], r["vues"]) for r in rows]
    with psycopg2.connect(**{**config.PG, "dbname": "elan_commerce"}) as conn, conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, """INSERT INTO public.kpi_1min
            (window_start,window_end,category,revenue_cents,orders_created,orders_paid,payments_failed,sessions,add_to_cart,page_views)
            VALUES %s ON CONFLICT (window_start,category) DO UPDATE SET
            revenue_cents=EXCLUDED.revenue_cents,orders_created=EXCLUDED.orders_created,
            orders_paid=EXCLUDED.orders_paid,payments_failed=EXCLUDED.payments_failed,
            sessions=EXCLUDED.sessions,add_to_cart=EXCLUDED.add_to_cart,page_views=EXCLUDED.page_views,updated_at=now()""", values)
        cur.execute("""INSERT INTO public.pipeline_status(component,last_event_time,last_batch_at)
            VALUES ('Lakehouse Delta / Spark',%s,now()) ON CONFLICT (component) DO UPDATE SET
            last_event_time=EXCLUDED.last_event_time,last_batch_at=now()""", (max_ts,))


def insert_quality(rows: list[dict]) -> None:
    if not rows:
        return
    cols = ["run_at", "layer", "dataset", "expectation", "success", "unexpected", "element_count"]
    with connect() as conn, conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur, f"INSERT INTO serving.data_quality ({', '.join(cols)}) VALUES %s", [[r[c] for c in cols] for r in rows])


def erased_keys() -> list[str]:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('serving.erased_subjects')")
        if not cur.fetchone()[0]:
            return []
        cur.execute("SELECT user_key FROM serving.erased_subjects")
        return [r[0] for r in cur.fetchall()]


def record_runtime(name: str, active: bool, batch_id: int = -1) -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS serving.pipeline_runtime (
            query_name text PRIMARY KEY,active boolean NOT NULL,last_batch_id bigint,
            updated_at timestamptz NOT NULL DEFAULT now())""")
        cur.execute("GRANT SELECT ON serving.pipeline_runtime TO app_user,bi_reader")
        cur.execute("""INSERT INTO serving.pipeline_runtime(query_name,active,last_batch_id)
            VALUES (%s,%s,%s) ON CONFLICT (query_name) DO UPDATE SET active=EXCLUDED.active,
            last_batch_id=EXCLUDED.last_batch_id,updated_at=now()""", (name, active, batch_id))
