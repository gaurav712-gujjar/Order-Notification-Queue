"""
consumers/inventory.py

Run with: python3 -m consumers.inventory

Notice how little is here — the read-loop, retry, idempotency, ack, and
consumer-group setup all live in BaseConsumer. This file only answers
one question: "what does inventory do with an order?"
"""

import json
import time
from typing import Dict, Any

import config
from consumers.base import BaseConsumer


class InventoryConsumer(BaseConsumer):
    GROUP_NAME = config.INVENTORY_GROUP
    CONSUMER_NAME = "inventory_worker_1"
    LOG_PREFIX = "inventory"

    def process(self, fields: Dict[str, Any]) -> str:
        order_id = fields.get("order_id")
        items = json.loads(fields.get("items") or "[]")

        # Real inventory logic would go here (reduce stock counts, etc.)
        time.sleep(0.2)  # simulate work

        return f"Stock reduced for order {order_id}: {items}"


if __name__ == "__main__":
    InventoryConsumer().run()