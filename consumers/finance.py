"""
consumers/finance.py

Run with: python3 -m consumers.finance
"""

import time
from typing import Dict, Any

import config
from consumers.base import BaseConsumer


class FinanceConsumer(BaseConsumer):
    GROUP_NAME = config.FINANCE_GROUP
    CONSUMER_NAME = "finance_worker_1"
    LOG_PREFIX = "finance"

    def process(self, fields: Dict[str, Any]) -> str:
        order_id = fields.get("order_id")
        total_amount = fields.get("total_amount")

        time.sleep(0.2)  # simulate work

        return f"Transaction recorded for order {order_id}: ${total_amount}"


if __name__ == "__main__":
    FinanceConsumer().run()