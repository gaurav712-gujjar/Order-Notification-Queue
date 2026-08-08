"""
consumers/base.py

BaseConsumer holds everything that's IDENTICAL across inventory, shipping,
and finance:
  - tracking each group's read position in MySQL (consumer_positions table)
  - the poll loop — MySQL has no blocking read like Redis' XREADGROUP, so
    we poll on an interval (config.POLL_INTERVAL_SECONDS) whenever the
    queue is empty
  - wiring into retry + idempotency + DLQ
  - advancing the position ("ack") once a message is handled
"""

import json
import time
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional

import config
from core.db_client import get_client
from reliability.idempotency import IdempotencyStore
from reliability.dead_letter import DeadLetterQueue
from reliability.retry import execute_with_retry


class BaseConsumer(ABC):
    GROUP_NAME: str = None
    CONSUMER_NAME: str = None
    LOG_PREFIX: str = None

    def __init__(self):
        if not self.GROUP_NAME or not self.CONSUMER_NAME:
            raise ValueError(f"{self.__class__.__name__} must set GROUP_NAME and CONSUMER_NAME")

        self.log_prefix = self.LOG_PREFIX or self.GROUP_NAME
        self.idempotency = IdempotencyStore(namespace=self.GROUP_NAME)
        self.dlq = DeadLetterQueue()

    @abstractmethod
    def process(self, fields: Dict[str, Any]) -> str:
        raise NotImplementedError

    def _setup_position(self):
        conn = get_client()
        with conn.cursor() as cur:
            cur.execute(
                f"INSERT IGNORE INTO {config.POSITIONS_TABLE} (group_name, last_id) VALUES (%s, 0)",
                (self.GROUP_NAME,),
            )
        print(f"[{self.log_prefix}] Consumer group '{self.GROUP_NAME}' ready")

    def _next_row(self) -> Optional[Dict[str, Any]]:
        conn = get_client()
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT last_id FROM {config.POSITIONS_TABLE} WHERE group_name=%s",
                (self.GROUP_NAME,),
            )
            last_id = cur.fetchone()["last_id"]
            cur.execute(
                f"SELECT * FROM {config.ORDERS_TABLE} WHERE id > %s ORDER BY id ASC LIMIT 1",
                (last_id,),
            )
            return cur.fetchone()

    def _advance(self, message_id: int):
        conn = get_client()
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE {config.POSITIONS_TABLE} SET last_id=%s WHERE group_name=%s",
                (message_id, self.GROUP_NAME),
            )

    def run(self):
        self._setup_position()
        print(f"[{self.log_prefix}] Listening for new orders...")

        while True:
            row = self._next_row()

            if row is None:
                time.sleep(config.POLL_INTERVAL_SECONDS)
                continue

            message_id = row["id"]
            items = row["items"]
            fields = {
                "event_id": row["event_id"],
                "order_id": row["order_id"],
                "customer_id": row["customer_id"],
                "items": items if isinstance(items, str) else json.dumps(items),
                "total_amount": row["total_amount"],
                "created_at": row["created_at"],
            }
            event_id = fields.get("event_id") or str(message_id)

            execute_with_retry(
                process_fn=self.process,
                consumer_group=self.GROUP_NAME,
                event_id=event_id,
                fields=fields,
                dlq=self.dlq,
                idempotency=self.idempotency,
            )

            self._advance(message_id)