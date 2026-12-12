#!/usr/bin/env python3
"""Generate synthetic FinTech events with Kafka delivery and schema guarantees."""

import json
import os
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient, Schema
from jsonschema import validate


BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:29092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
REGIONS = ["us-east", "us-west", "eu-central", "ap-southeast"]
CURRENCIES = ["USD", "EUR", "GBP", "JPY"]
TIER_BY_ACCOUNT = {
    "acct-0001": ("platinum", 12),
    "acct-0002": ("gold", 28),
    "acct-0003": ("silver", 45),
    "acct-0004": ("basic", 67),
}

running = True


def stop_handler(_signum, _frame):
    global running
    running = False


signal.signal(signal.SIGINT, stop_handler)
signal.signal(signal.SIGTERM, stop_handler)


def utc_now():
    return datetime.now(timezone.utc)


def isoformat(value):
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def load_schema(name):
    return (Path(__file__).parent / "schemas" / name).read_text(encoding="utf-8")


def register_subjects(registry):
    subjects = {
        "payment-transactions-value": "payment-transactions.json",
        "user-activity-logs-value": "user-activity-logs.json",
        "account-profiles-value": "account-profiles.json",
    }
    for subject, filename in subjects.items():
        schema_text = load_schema(filename)
        registry.register_schema(subject, Schema(schema_text, schema_type="JSON"))


def delivery_report(error, message):
    if error is not None:
        print(f"Kafka delivery failed: {error}")


def build_producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
        "retries": 100000,
        "linger.ms": 5,
        "batch.num.messages": 1000,
        "compression.type": "lz4",
    })


def make_payment(now, account_id=None, event_time=None):
    account_id = account_id or f"acct-{random.randint(1, 400):04d}"
    event_time = event_time or now
    return {
        "event_id": str(uuid.uuid4()),
        "account_id": account_id,
        "transaction_id": f"txn-{uuid.uuid4().hex[:12]}",
        "amount": round(random.lognormvariate(3.8, 1.15), 2),
        "currency": random.choice(CURRENCIES),
        "region": random.choice(REGIONS),
        "merchant": random.choice(["MarketPlace", "TransitHub", "CloudNova", "GreenGrocer", "HotelAtlas"]),
        "status": random.choices(
            ["approved", "declined", "pending", "reversed"],
            weights=[88, 7, 3, 2],
            k=1,
        )[0],
        "event_time": isoformat(event_time),
    }


def make_activity(now, account_id=None, event_time=None):
    account_id = account_id or f"acct-{random.randint(1, 400):04d}"
    return {
        "event_id": str(uuid.uuid4()),
        "account_id": account_id,
        "session_id": f"sess-{account_id}-{random.randint(1, 8)}",
        "activity": random.choice(["page_view", "add_to_cart", "checkout", "payment", "logout"]),
        "device": random.choice(["web", "ios", "android"]),
        "event_time": isoformat(event_time or now),
    }


def main():
    registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    register_subjects(registry)

    producer = build_producer()
    recent_payments = {}
    sequence = 0

    print("Producing payment transactions, activity logs, and account profiles...")
    while running:
        now = utc_now()
        sequence += 1

        account_id = f"acct-{random.randint(1, 400):04d}"
        event_time = now

        # Roughly 12% of events arrive 15-180 seconds behind event time.
        if random.random() < 0.12:
            event_time = now - timedelta(seconds=random.randint(15, 180))

        payment = make_payment(now, account_id, event_time)

        # About 8% of payments are duplicates with the same event_id.
        if random.random() < 0.08 and recent_payments:
            payment = random.choice(list(recent_payments.values()))
            account_id = payment["account_id"]

        validate(instance=payment, schema=json.loads(load_schema("payment-transactions.json")))
        payment_bytes = json.dumps(payment, separators=(",", ":")).encode("utf-8")
        producer.produce(
            "payment-transactions",
            key=account_id.encode("utf-8"),
            value=payment_bytes,
            on_delivery=delivery_report,
        )
        recent_payments[account_id] = payment
        if len(recent_payments) > 50:
            recent_payments.pop(next(iter(recent_payments)))

        if sequence % 3 == 0:
            activity = make_activity(now, account_id)
            validate(instance=activity, schema=json.loads(load_schema("user-activity-logs.json")))
            activity_bytes = json.dumps(activity, separators=(",", ":")).encode("utf-8")
            producer.produce(
                "user-activity-logs",
                key=account_id.encode("utf-8"),
                value=activity_bytes,
                on_delivery=delivery_report,
            )

        if sequence % 20 == 0:
            tier, risk_score = TIER_BY_ACCOUNT.get(account_id, (
                random.choice(["basic", "silver", "gold"]),
                random.randint(20, 75),
            ))
            profile = {
                "account_id": account_id,
                "tier": tier,
                "risk_score": risk_score,
                "credit_limit": {"basic": 1000, "silver": 5000, "gold": 15000, "platinum": 50000}[tier],
                "updated_at": isoformat(now),
            }
            validate(instance=profile, schema=json.loads(load_schema("account-profiles.json")))
            profile_bytes = json.dumps(profile, separators=(",", ":")).encode("utf-8")
            producer.produce(
                "account-profiles",
                key=account_id.encode("utf-8"),
                value=profile_bytes,
                on_delivery=delivery_report,
            )

        producer.poll(0)
        time.sleep(0.025)

    producer.flush(10)


if __name__ == "__main__":
    main()
