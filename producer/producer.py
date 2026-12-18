"""Producteur d'evenements de commandes e-commerce (simulation).

Une fraction des evenements est volontairement corrompue (DIRTY_RATIO)
pour alimenter plus tard le controle qualite : montant negatif, client
manquant, doublon, devise inconnue, date dans le futur.
"""
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")
EPS = float(os.getenv("EVENTS_PER_SECOND", "5"))
DIRTY_RATIO = float(os.getenv("DIRTY_RATIO", "0.08"))

CITIES = ["Dakar", "Thies", "Saint-Louis", "Touba", "Kaolack", "Ziguinchor", "Mbour"]
PRODUCTS = {
    "P001": ("Smartphone", 85000), "P002": ("Casque audio", 18000),
    "P003": ("Cable USB-C", 2500), "P004": ("Montre connectee", 32000),
    "P005": ("Chargeur rapide", 7500), "P006": ("Ordinateur portable", 320000),
}
PAYMENTS = ["wave", "orange_money", "carte", "cash_livraison"]

_last_event = None


def clean_event() -> dict:
    pid = random.choice(list(PRODUCTS))
    name, price = PRODUCTS[pid]
    qty = random.randint(1, 4)
    return {
        "event_id": str(uuid.uuid4()),
        "order_id": f"ORD-{random.randint(100000, 999999)}",
        "customer_id": f"C{random.randint(1, 2000):05d}",
        "product_id": pid,
        "product_name": name,
        "quantity": qty,
        "unit_price": price,
        "amount": price * qty,
        "currency": "XOF",
        "payment_method": random.choice(PAYMENTS),
        "city": random.choice(CITIES),
        "event_time": datetime.now(timezone.utc).isoformat(),
    }


def corrupt(ev: dict) -> dict:
    kind = random.choice(["neg_amount", "no_customer", "duplicate", "bad_currency", "future"])
    if kind == "neg_amount":
        ev["amount"] = -abs(ev["amount"])
    elif kind == "no_customer":
        ev["customer_id"] = None
    elif kind == "duplicate" and _last_event:
        return dict(_last_event)
    elif kind == "bad_currency":
        ev["currency"] = "???"
    elif kind == "future":
        ev["event_time"] = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    return ev


def main():
    global _last_event
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    print(f"Producteur -> {BOOTSTRAP} topic={TOPIC} ({EPS} evt/s)")
    sent = 0
    try:
        while True:
            ev = clean_event()
            if random.random() < DIRTY_RATIO:
                ev = corrupt(ev)
            else:
                _last_event = ev
            producer.produce(TOPIC, key=str(ev.get("order_id")), value=json.dumps(ev))
            producer.poll(0)
            sent += 1
            if sent % 50 == 0:
                print(f"{sent} evenements envoyes")
            time.sleep(1 / EPS)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
