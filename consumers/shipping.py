"""
consumers/shipping.py

Run with: python3 -m consumers.shipping

Has a deliberate SIMULATED_FAILURE_RATE so you can watch the retry +
backoff + dead-letter path fire when running the demo. Set to 0 for
normal ("always succeeds") behavior.
"""

import random
import time
from typing import Dict, Any

import config
from consumers.base import BaseConsumer


class ShippingConsumer(BaseConsumer):
    GROUP_NAME = config.SHIPPING_GROUP
    CONSUMER_NAME = "shipping_worker_1"
    LOG_PREFIX = "shipping"

    SIMULATED_FAILURE_RATE = 0.4  # demo only — set to 0 to disable

    def process(self, fields: Dict[str, Any]) -> str:
        order_id = fields.get("order_id")
        customer_id = fields.get("customer_id")

        if random.random() < self.SIMULATED_FAILURE_RATE:
            raise RuntimeError("Simulated shipping carrier API timeout")

        time.sleep(0.2)  # simulate work

        return f"Shipment created for order {order_id} (customer {customer_id})"


if __name__ == "__main__":
    ShippingConsumer().run()