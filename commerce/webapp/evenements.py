"""Publication des événements de la boutique dans Kafka (même format que le générateur, partie 5.1).

Si Kafka n'est pas lancé, la boutique continue de fonctionner : l'événement est simplement ignoré.
"""

import json
import os
import uuid
from datetime import datetime, timezone

import streamlit as st
from bigdata_events import publier_bigdata

TOPIC_PAR_TYPE = {
    "session_start": "navigation",
    "page_view": "navigation",
    "product_view": "navigation",
    "add_to_cart": "navigation",
    "order_created": "orders",
    "payment_succeeded": "payments",
    "payment_failed": "payments",
}


@st.cache_resource
def _producteur():
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP")
    if not bootstrap:
        return None
    try:
        from confluent_kafka import Producer
        return Producer({"bootstrap.servers": bootstrap, "message.timeout.ms": 5000, "client.id": "webapp"})
    except Exception:
        return None


def session_id() -> str:
    if "session_id" not in st.session_state:
        st.session_state.session_id = f"s-{uuid.uuid4().hex[:12]}"
    return st.session_state.session_id


def publier(event_type, customer_id=None, order_id=None, product_id=None, category=None, amount=None,
            session=None, event_time=None, qty=1):
    evenement = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_time": (event_time or datetime.now(timezone.utc)).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "source": "webapp",
        "session_id": session or session_id(),
        "customer_id": f"c-{customer_id}" if customer_id else None,
        "order_id": f"o-{order_id}" if order_id else None,
        "product_id": f"p-{product_id}" if product_id else None,
        "category": category,
        "amount": amount,
        "qty": qty,
    }
    producteur = _producteur()
    if producteur is None:
        return False
    try:
        producteur.produce(
            TOPIC_PAR_TYPE[event_type],
            key=evenement["order_id"] or evenement["session_id"],
            value=json.dumps(evenement, ensure_ascii=False),
        )
        publier_bigdata(producteur, evenement, debut=event_type != "session_start" and
                       not session and not st.session_state.get("bigdata_started", False))
        st.session_state.bigdata_started = True
        producteur.poll(0)
        return True
    except Exception:
        return False
