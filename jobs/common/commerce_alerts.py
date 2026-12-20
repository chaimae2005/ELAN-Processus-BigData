"""Règles du ELAN appliquées aux KPI Gold, avec les seuils de son administration."""
import psycopg2
import psycopg2.extras
from common import config


def evaluate():
    opened = []
    with psycopg2.connect(**{**config.PG, "dbname": "elan_commerce"}) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM public.alert_rules WHERE active ORDER BY code")
            for rule in cur.fetchall():
                minutes = rule["window_minutes"]

                def window(delay=0, width=None):
                    cur.execute("""SELECT coalesce(sum(revenue_cents),0) AS ca,
                        coalesce(sum(orders_created),0) AS orders,coalesce(sum(orders_paid),0) AS paid,
                        coalesce(sum(payments_failed),0) AS failed,coalesce(sum(sessions),0) AS sessions
                        FROM public.kpi_1min WHERE category='ALL'
                        AND window_start >= now()-make_interval(mins=>%s)
                        AND window_start < now()-make_interval(mins=>%s)""", (delay+(width or minutes), delay))
                    return cur.fetchone()

                current = window()
                code, threshold, observed, triggered = rule["code"], rule["threshold"], 0.0, False
                if code == "AL-01":
                    attempts = current["paid"] + current["failed"]
                    observed = current["failed"] / attempts if attempts else 0
                    triggered = attempts >= rule["min_volume"] and observed > threshold
                elif code == "AL-02":
                    previous = window(1440)
                    observed = current["ca"] / previous["ca"] if previous["ca"] else 1
                    triggered = previous["orders"] >= rule["min_volume"] and observed < threshold
                elif code == "AL-03":
                    baseline = window(minutes, 60)
                    expected = baseline["orders"] * minutes / 60
                    observed = current["orders"] / expected if expected else 0
                    triggered = current["orders"] >= rule["min_volume"] and expected > 0 and observed > threshold
                elif code == "AL-04":
                    observed = current["paid"] / current["sessions"] if current["sessions"] else 0
                    triggered = current["sessions"] >= rule["min_volume"] and observed < threshold
                if not triggered:
                    continue
                cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("commerce-alert-" + code,))
                cur.execute("""SELECT id FROM public.alerts WHERE rule_code=%s
                    AND created_at > now()-make_interval(mins=>%s) LIMIT 1""",
                            (code, rule["cooldown_minutes"]))
                if not cur.fetchone():
                    cur.execute("""INSERT INTO public.alerts(rule_code,window_start,observed_value,threshold)
                        VALUES (%s,now()-make_interval(mins=>%s),%s,%s)""", (code, minutes, float(observed), threshold))
                    opened.append(code)
    return opened
