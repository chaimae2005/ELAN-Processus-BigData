"""Tests de la boutique sans base de données : canal, appareil, blocage de compte, contrat des événements."""
import importlib
import sys
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "commerce" / "boutique"))
from fastapi import HTTPException  # noqa: E402
from starlette.requests import Request  # noqa: E402

main = importlib.import_module("main")
from bigdata_events import normaliser, publier_bigdata  # noqa: E402

IPHONE = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148 Safari"
WINDOWS = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130"


def requete(ua=WINDOWS, referer=None, query=""):
    headers = [(b"user-agent", ua.encode())] + ([(b"referer", referer.encode())] if referer else [])
    return Request({"type": "http", "method": "GET", "path": "/", "headers": headers,
                    "query_string": query.encode(), "session": {}})


@pytest.mark.parametrize("ua,attendu", [
    (IPHONE, "mobile"), (WINDOWS, "desktop"), ("Mozilla/5.0 (iPad; CPU OS 16_0)", "tablet"),
    ("Mozilla/5.0 (Linux; Android 14; SM-X200)", "tablet"), ("Mozilla/5.0 (Linux; Android 14) Mobile", "mobile"),
    ("Mozilla/5.0 (compatible; Googlebot/2.1)", "bot")])
def test_appareil(ua, attendu):
    assert main.appareil(requete(ua)) == attendu


@pytest.mark.parametrize("referer,query,attendu", [
    (None, "", "direct"), ("https://www.google.com/", "", "search"), ("https://l.facebook.com/x", "", "social"),
    ("https://monsite.com/", "", "direct"), (None, "utm_medium=email", "email"), (None, "utm_medium=cpc", "ads"),
    ("https://www.google.com/", "utm_source=newsletter", "email")])
def test_canal(referer, query, attendu):
    assert main.canal(requete(referer=referer, query=query)) == attendu


def test_compte_bloque_meme_avec_le_bon_mot_de_passe(monkeypatch):
    user = {"id": 7, "nom": "N", "email": "a@b.ma", "role": "CLIENT", "active": True, "password_hash": "x"}
    monkeypatch.setattr(main, "lire_un", lambda sql, p=None: {"n": 5} if "audit_log" in sql else user)
    monkeypatch.setattr(main.bcrypt, "checkpw", lambda *a: True)
    with pytest.raises(HTTPException) as erreur:
        main.connexion(main.Connexion(email="a@b.ma", mot_de_passe="bon"), requete())
    assert erreur.value.status_code == 429


def test_evenement_normalise():
    e = normaliser({"event_id": "e", "event_type": "product_view", "event_time": "2026-12-01T10:00:00Z",
                    "session_id": "s-1", "customer_id": "c-12", "product_id": "p-3", "order_id": None,
                    "amount": 9900, "qty": 2, "device": "mobile", "traffic_source": "search", "city": "Fès"})
    assert (e["event_type"], e["session_id"], e["user_id"], e["product_id"]) == ("page_view", "ELAN-s-1", -12, "ELAN-p-3")
    assert (e["price"], e["qty"], e["device"], e["traffic_source"], e["city"]) == (99.0, 2, "mobile", "search", "Fès")
    assert "email" not in e and "nom" not in e


def test_premier_evenement_ouvre_la_session():
    class Producteur:
        types = []

        def produce(self, topic, key=None, value=None):
            self.types.append(__import__("json").loads(value)["event_type"])

        def poll(self, *_):
            pass

    publier_bigdata(Producteur(), {"event_id": "e", "event_type": "page_view", "event_time": "t", "session_id": "s"}, True)
    assert Producteur.types == ["session_start", "page_view"]
