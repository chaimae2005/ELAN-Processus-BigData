"""Vérifie les droits du client sur un compte de test, sans données personnelles réelles."""
import http.cookiejar
import json
import uuid
import urllib.request
import urllib.error

session = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))


def call(path, body=None, status=200):
    req = urllib.request.Request("http://localhost:8000" + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"})
    try:
        response = session.open(req, timeout=20)
    except urllib.error.HTTPError as exc:
        response = exc
    payload = json.load(response)
    assert response.status == status, (path, response.status)
    return payload


user = call("/api/inscription", {"nom": "Compte test effacement", "email": f"rgpd.{uuid.uuid4().hex[:8]}@elan.invalid",
                                "mot_de_passe": "TestEffacement2026!"})
call("/api/confidentialite/consentement", {"accord": True})
assert call("/api/confidentialite")["consent_marketing"] is True
export = call("/api/mes-donnees")
assert export["compte"]["id"] == user["id"]
call("/api/confidentialite/consentement", {"accord": False})
assert call("/api/confidentialite")["consent_marketing"] is False
request = call("/api/confidentialite/effacement", {})
call("/api/mes-donnees", status=401)
assert call("/api/moi") is None
print(json.dumps({"ok": True, "client_test": user["id"], "demande": request["demande"],
                  "consentement_modifiable": True, "export": True, "acces_revoque": True}))
