"""Adaptateur du contrat ELAN vers le lakehouse, sans modifier le front-end."""
import json
import uuid


def normaliser(event):
    uid = event.get("customer_id")
    pid = event.get("product_id")
    oid = event.get("order_id")
    kind = "page_view" if event["event_type"] == "product_view" else event["event_type"]
    amount = float(event["amount"]) / 100 if event.get("amount") is not None else None
    return {
        "event_id": event["event_id"], "event_type": kind, "event_ts": event["event_time"],
        "session_id": "ELAN-" + event["session_id"],
        "user_id": -int(str(uid).removeprefix("c-")) if uid else None,
        "product_id": "ELAN-" + str(pid) if pid else None,
        "order_id": "ELAN-" + str(oid) if oid else None,
        "category": event.get("category"), "amount": amount,
        "price": amount if pid else None, "qty": int(event.get("qty", 1)) if pid else None,
        "device": event.get("device") or "desktop", "traffic_source": event.get("traffic_source") or "direct",
        "city": event.get("city"),
        "payment_method": event.get("payment_method") or ("carte" if kind.startswith("payment_") else None),
        "producer": "commerce-" + event.get("source", "boutique"), "schema_version": 1,
    }


def publier_bigdata(producer, event, debut=False):
    normalized = normaliser(event)
    if debut:
        first = {**normalized, "event_id": str(uuid.uuid4()), "event_type": "session_start",
                 "product_id": None, "order_id": None, "price": None, "qty": None, "amount": None,
                 "payment_method": None}
        producer.produce("ecom.events", key=first["session_id"], value=json.dumps(first, ensure_ascii=False))
    producer.produce("ecom.events", key=normalized["session_id"], value=json.dumps(normalized, ensure_ascii=False))
    producer.poll(0)
