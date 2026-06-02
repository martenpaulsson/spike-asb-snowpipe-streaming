"""
Test producer: sends fake asset transaction events to Azure Service Bus.

Usage:
    pip install azure-servicebus faker
    python send_test_events.py --count 10
    python send_test_events.py --count 100 --delay 0.5   # 0.5s between messages
    python send_test_events.py --continuous --delay 2.0   # send every 2s until Ctrl+C
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from azure.servicebus import ServiceBusClient, ServiceBusMessage
from faker import Faker

fake = Faker()

# ── Configuration ─────────────────────────────────────────────────────────────

def _load_from_local_settings() -> dict:
    """Load values from local.settings.json (Azure Functions convention)."""
    settings_path = os.path.join(os.path.dirname(__file__), "local.settings.json")
    if os.path.exists(settings_path):
        with open(settings_path) as f:
            return json.load(f).get("Values", {})
    return {}


_local_settings = _load_from_local_settings()

CONNECTION_STRING = os.environ.get(
    "ASB_CONNECTION_STRING",
    _local_settings.get("ASB_CONNECTION_STRING", ""),
)
QUEUE_NAME = os.environ.get(
    "ASB_QUEUE_NAME",
    _local_settings.get("ASB_QUEUE_NAME", "spike-events"),
)

# ── Asset transaction domain ──────────────────────────────────────────────────
ASSET_CLASSES = ["equity", "fixed_income", "real_estate", "private_equity", "cash"]
ACTIONS = ["buy", "sell", "rebalance", "dividend", "transfer_in", "transfer_out"]
CURRENCIES = ["EUR", "USD", "SEK", "GBP"]
PORTFOLIOS = [f"PF-{i:04d}" for i in range(1, 21)]  # 20 fake portfolios


def generate_asset_transaction() -> dict:
    """Generate a single fake asset transaction event."""
    asset_class = random.choice(ASSET_CLASSES)
    action = random.choice(ACTIONS)

    # Price and quantity vary by asset class
    if asset_class == "real_estate":
        quantity = 1
        unit_price = round(random.uniform(500_000, 5_000_000), 2)
    elif asset_class == "private_equity":
        quantity = random.randint(1, 50)
        unit_price = round(random.uniform(10_000, 500_000), 2)
    elif asset_class == "cash":
        quantity = 1
        unit_price = round(random.uniform(10_000, 1_000_000), 2)
    else:
        quantity = random.randint(1, 10_000)
        unit_price = round(random.uniform(5, 2_000), 4)

    return {
        "transaction_id": str(uuid.uuid4()),
        "portfolio_id": random.choice(PORTFOLIOS),
        "asset_id": f"ISIN-{fake.bothify(text='??######').upper()}",
        "asset_name": fake.company() + (" Fund" if asset_class == "private_equity" else " " + asset_class.replace("_", " ").title()),
        "asset_class": asset_class,
        "action": action,
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": round(quantity * unit_price, 2),
        "currency": random.choice(CURRENCIES),
        "trade_date": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "settlement_date": fake.date_between(start_date="today", end_date="+3d").isoformat(),
        "counterparty": fake.company(),
        "broker": random.choice(["Nordea Markets", "SEB", "OP Markets", "Goldman Sachs", "JPMorgan"]),
        "status": random.choice(["confirmed", "pending", "settled"]),
    }


def send_messages(count: int, delay: float, continuous: bool):
    """Send asset transaction events to ASB."""
    client = ServiceBusClient.from_connection_string(CONNECTION_STRING)

    with client:
        sender = client.get_queue_sender(queue_name=QUEUE_NAME)
        with sender:
            sent = 0
            try:
                while continuous or sent < count:
                    event = generate_asset_transaction()
                    msg = ServiceBusMessage(
                        body=json.dumps(event),
                        content_type="application/json",
                        subject=f"asset_transaction.{event['action']}",
                        correlation_id=event["transaction_id"],
                    )
                    sender.send_messages(msg)
                    sent += 1
                    print(
                        f"[{sent}] Sent: {event['action']} "
                        f"{event['asset_class']} "
                        f"{event['total_amount']} {event['currency']} "
                        f"→ {event['portfolio_id']}"
                    )
                    if delay > 0:
                        time.sleep(delay)
            except KeyboardInterrupt:
                print(f"\nStopped. Total messages sent: {sent}")

    print(f"Done. {sent} message(s) sent to queue '{QUEUE_NAME}'.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Send fake asset transactions to ASB")
    parser.add_argument("--count", type=int, default=10, help="Number of messages to send")
    parser.add_argument("--delay", type=float, default=0.2, help="Delay between messages (seconds)")
    parser.add_argument("--continuous", action="store_true", help="Send continuously until Ctrl+C")
    args = parser.parse_args()

    send_messages(count=args.count, delay=args.delay, continuous=args.continuous)
