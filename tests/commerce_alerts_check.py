"""Test d'intégration AL-01 et anti-doublon. Les lignes temporaires sont retirées."""
import os
import psycopg2
from common.commerce_alerts import evaluate

conn = psycopg2.connect(host="postgres",dbname="elan_commerce",user="commerce_app",password=os.environ["APP_DB_PASSWORD"])
conn.autocommit = True
cur = conn.cursor()
cur.execute("SELECT date_trunc('minute',now())")
minute = cur.fetchone()[0]
cur.execute("SELECT 1 FROM kpi_1min WHERE window_start=%s AND category='ALL'", (minute,))
assert not cur.fetchone(), "Choisir une minute sans données pour ce test"
cur.execute("SELECT coalesce(max(id),0) FROM alerts")
before = cur.fetchone()[0]
created = []
try:
    cur.execute("INSERT INTO kpi_1min(window_start,window_end,category,payments_failed) VALUES (%s,%s+interval '1 minute','ALL',50)",
                (minute,minute))
    assert "AL-01" in evaluate(), "L'alerte d'échec de paiement n'est pas déclenchée"
    cur.execute("SELECT id FROM alerts WHERE id>%s", (before,))
    created = [r[0] for r in cur.fetchall()]
    assert "AL-01" not in evaluate(), "Le cooldown ne bloque pas les doublons"
    print("PASS : AL-01 déclenchée, seconde alerte bloquée par le cooldown")
finally:
    if created:
        cur.execute("DELETE FROM alerts WHERE id=ANY(%s)", (created,))
    cur.execute("DELETE FROM kpi_1min WHERE window_start=%s AND category='ALL'", (minute,))
    cur.close()
    conn.close()
