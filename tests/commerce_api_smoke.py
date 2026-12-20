"""Parcours API de la boutique. Crée uniquement des données de test simulées."""
import http.cookiejar
import json
import uuid
import urllib.error
import urllib.request

BASE = "http://localhost:8000"
opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))


def call(path, data=None, expected=200):
    request = urllib.request.Request(BASE + path, data=json.dumps(data).encode() if data is not None else None,
                                     headers={"Content-Type": "application/json"})
    try:
        response = opener.open(request, timeout=20)
    except urllib.error.HTTPError as error:
        response = error
    body = json.load(response)
    assert response.status == expected, (path, response.status, body)
    return body


products = call("/api/produits")
assert len(products) >= 24
email = f"validation.{uuid.uuid4().hex[:8]}@elan.invalid"
user = call("/api/inscription", {"nom": "Validation boutique Big Data", "email": email,
                                "mot_de_passe": "Validation2026!"})
assert user["role"] == "CLIENT"
for product in products[:2]:
    call("/api/evenement", {"type": "product_view", "product_id": product["id"]})
    call("/api/evenement", {"type": "add_to_cart", "product_id": product["id"]})
order = call("/api/commandes", {"lignes": [{"product_id": p["id"], "quantite": 1} for p in products[:2]]})
assert order["total_cents"] == sum(p["prix_cents"] for p in products[:2])
call(f"/api/commandes/{order['id']}/payer", {"refus_banque": True}, expected=402)
call(f"/api/commandes/{order['id']}/payer", {"refus_banque": False})
call(f"/api/commandes/{order['id']}/payer", {"refus_banque": False}, expected=409)
call("/api/confidentialite/consentement", {"accord": True})
export = call("/api/mes-donnees")
assert export["preferences"]["consent_marketing"] is True
assert any(o["id"] == order["id"] for o in export["commandes"])
assert "password" not in json.dumps(export).lower()
print(json.dumps({"ok": True, "produits": len(products), "commande_test": order["id"],
                  "client_test": user["id"], "identifiant_lakehouse": f"ELAN-o-{order['id']}",
                  "montant_cents": order["total_cents"], "paiement_refuse_puis_accepte": True,
                  "double_paiement_bloque": True, "export_et_consentement": True}, ensure_ascii=False))
