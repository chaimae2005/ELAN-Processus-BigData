"""Tests sans Docker : python -m pytest tests/test_regles_metier.py  (nécessite pyspark et Java)."""
import datetime as dt
import random
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "jobs")]

from generator import generator as gen  # noqa: E402


def test_anomalies_seulement_sur_la_navigation():
    """Un paiement corrompu irait en quarantaine et ferait diverger le CA des KPI et celui du cube."""
    rng = random.Random(1)
    start = dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc)
    paiement = {"event_id": "e", "event_type": "payment_succeeded", "session_id": "s", "order_id": "o", "amount": 10.0}
    vue = {"event_id": "v", "event_type": "page_view", "session_id": "s", "price": 10.0}
    sorties = [ev for _, ev in gen.materialize(rng, start, [(0, paiement), (1, vue)] * 5000)]
    attendu = {**paiement, "event_ts": gen.iso(start)}
    assert all(ev == attendu for ev in sorties if ev.get("order_id"))
    assert any(ev["event_type"] == "pageview" or ev["session_id"] is None for ev in sorties)


def test_commande_refusee_visible_dans_le_cube():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    from common.transforms import with_refused_status

    spark = pyspark_sql.SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    orders = spark.sql("""SELECT * FROM VALUES ('a','en attente de paiement'), ('b','payée'),
                          ('c','en attente de paiement'), ('d','annulée') AS t(id, status)""")
    payments = spark.sql("""SELECT * FROM VALUES ('a','ECHOUE','c'), ('a','ECHOUE','c'), ('b','ECHOUE','c'),
                            ('b','REUSSI','c'), ('d','ECHOUE','c') AS t(order_id, status, _op)""")
    result = {r["id"]: r["status"] for r in with_refused_status(orders, payments).collect()}
    assert result == {"a": "paiement refusé", "b": "payée", "c": "en attente de paiement", "d": "annulée"}
    spark.stop()


def test_robots_exclus_en_logique_v2():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    from common.transforms import compute_kpis

    spark = pyspark_sql.SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    events = spark.sql("""SELECT timestamp'2026-12-01 10:00:05' event_time, * FROM VALUES
        ('Mode','session_start',CAST(NULL AS DOUBLE),false), ('Mode','session_start',NULL,true),
        ('Mode','payment_succeeded',250.0,false) AS t(category, event_type, amount, is_bot)""")

    def total(version):
        return next(r for r in compute_kpis(events, "day", version).collect() if r["category"] == "Toutes")

    v1, v2 = total(1), total(2)
    assert (v1["sessions"], v2["sessions"]) == (2, 1)
    assert v1["ca"] == v2["ca"] == 250.0 and v1["payees"] == v2["payees"] == 1
    spark.stop()


def test_catalogue_complet():
    yaml = pytest.importorskip("yaml")
    cat = yaml.safe_load((ROOT / "governance" / "catalog.yaml").read_text(encoding="utf-8"))
    for name, table in cat["tables"].items():
        assert table["owner"] in cat["owners"], name
        assert table["columns"] and table["retention"] and table["upstream"], name


def test_flux_bloque_detecte():
    pytest.importorskip("pyspark.sql")
    from common.spark import progress_age

    class Flux:
        lastProgress = {"timestamp": "2026-12-22T00:13:55.000Z", "batchId": 54}

    progression = dt.datetime(2026, 12, 22, 0, 13, 55, tzinfo=dt.timezone.utc).timestamp()
    assert progress_age(Flux(), progression - 1000, now=progression + 720) == 720
    Flux.lastProgress = None  # aucun lot terminé : l'attente se compte depuis le démarrage
    assert progress_age(Flux(), progression, now=progression + 30) == 30


def test_bornes_de_recherche():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    from common.spark import bounds

    spark = pyspark_sql.SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    lot = spark.sql("""SELECT * FROM VALUES (date'2026-12-20', timestamp'2026-12-20 10:00:00'),
                       (date'2026-12-22', timestamp'2026-12-22 08:00:00') AS t(event_date, window_start)""")
    cible = spark.sql("""SELECT explode(sequence(date'2026-12-15', date'2026-12-26')) AS event_date""").alias("t")
    gardees = [r[0].day for r in cible.filter("true" + bounds(lot, "event_date", 1)).collect()]
    assert gardees == [19, 20, 21, 22, 23]
    assert "2026-12-22 08:00:00" in bounds(lot, "window_start") and bounds(lot, None) == ""
    spark.stop()
