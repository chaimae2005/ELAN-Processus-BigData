"""Moteur d'alertes temps réel (AL-01 à AL-04), évalué après chaque micro-lot Gold.

Les seuils sont lus dans app.alert_thresholds : l'administrateur les modifie depuis l'application,
sans toucher au code. Un anti-spam (cooldown) empêche de rouvrir la même alerte trop souvent.
"""
from __future__ import annotations

from common.pg import connect

KPI = "serving.kpi_minute"


def _sum(cur, start_sql: str, end_sql: str = "now()") -> dict:
    cur.execute(
        f"""SELECT COALESCE(SUM(vues),0), COALESCE(SUM(commandes),0), COALESCE(SUM(payees),0),
                   COALESCE(SUM(echecs),0), COALESCE(SUM(sessions),0), COALESCE(SUM(ca),0)
            FROM {KPI} WHERE category='Toutes' AND window_start >= {start_sql} AND window_start < {end_sql}""")
    v, c, p, e, s, ca = cur.fetchone()
    return {"vues": float(v), "commandes": float(c), "payees": float(p), "echecs": float(e), "sessions": float(s),
            "ca": float(ca)}


def _fmt(x: float) -> str:
    return f"{x:.1f}".replace(".", ",")


def evaluate() -> list[str]:
    opened = []
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT fail_rate, fail_min, drop_ratio, spike_factor, conv_rate, conv_min_sessions, cooldown_min "
                    "FROM app.alert_thresholds WHERE id=1")
        fail_rate, fail_min, drop_ratio, spike, conv_rate, conv_min, cooldown = [float(x) for x in cur.fetchone()]
        candidates = []

        w5 = _sum(cur, "now() - interval '5 minutes'")
        tent = w5["payees"] + w5["echecs"]
        if tent >= fail_min and tent > 0:
            rate = 100 * w5["echecs"] / tent
            if rate > fail_rate:
                candidates.append(("AL-01", "Taux d'échec de paiement élevé",
                                   f"{_fmt(rate)} % d'échecs sur 5 minutes ({int(tent)} tentatives)", f"{_fmt(fail_rate)} %"))

        w30 = _sum(cur, "now() - interval '30 minutes'")
        y30 = _sum(cur, "now() - interval '1 day 30 minutes'", "now() - interval '1 day'")
        if y30["ca"] > 0:
            ratio = 100 * w30["ca"] / y30["ca"]
            if ratio < drop_ratio:
                candidates.append(("AL-02", "Chute des ventes",
                                   f"CA 30 min = {_fmt(ratio)} % de la veille", f"{_fmt(drop_ratio)} %"))

        cur.execute(f"""SELECT COALESCE(AVG(c),0) FROM (
                          SELECT date_bin('5 minutes', window_start, timestamp '2000-01-01') b, SUM(commandes) c
                          FROM {KPI} WHERE category='Toutes'
                            AND window_start >= now() - interval '2 hours 5 minutes'
                            AND window_start <  now() - interval '5 minutes' GROUP BY 1) x""")
        avg5 = float(cur.fetchone()[0])
        if avg5 >= 1 and w5["commandes"] > spike * avg5:
            candidates.append(("AL-03", "Pic de commandes",
                               f"{_fmt(w5['commandes'] / avg5)} × la moyenne des fenêtres de 5 minutes", f"{_fmt(spike)} ×"))

        w60 = _sum(cur, "now() - interval '60 minutes'")
        if w60["sessions"] >= conv_min:
            conv = 100 * w60["payees"] / w60["sessions"]
            if conv < conv_rate:
                candidates.append(("AL-04", "Faible conversion", f"Conversion 1 h = {_fmt(conv)} %", f"{_fmt(conv_rate)} %"))

        for code, rule, observed, threshold in candidates:
            cur.execute("SELECT 1 FROM app.alerts WHERE code=%s AND opened_at > now() - make_interval(mins => %s)",
                        (code, int(cooldown)))
            if cur.fetchone():
                continue  # anti-spam
            cur.execute("INSERT INTO app.alerts(code, rule, observed, threshold) VALUES (%s,%s,%s,%s) RETURNING id",
                        (code, rule, observed, threshold))
            aid = cur.fetchone()[0]
            cur.execute("INSERT INTO app.alert_history(alert_id, author, state) VALUES (%s,'moteur d''alertes','ouverte')", (aid,))
            opened.append(code)
    return opened
