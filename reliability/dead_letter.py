"""
reliability/dead_letter.py

Holds events that failed processing even after all retries. Stored as a
MySQL table (config.DLQ_TABLE) so it can be inspected, alerted on, or
manually replayed later — instead of the event just disappearing or
blocking the main queue forever.
"""

from datetime import datetime
from typing import Dict, Any, List

import config
from core.db_client import get_client


class DeadLetterQueue:

    def add(self, consumer_group: str, event_id: str, original_fields: Dict[str, Any],
            error: str, attempts: int):
        conn = get_client()
        with conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO {config.DLQ_TABLE} "
                f"(original_event_id, consumer_group, error, attempts, failed_at, "
                f" orig_order_id, orig_customer_id, orig_items, orig_total_amount) "
                f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    event_id,
                    consumer_group,
                    error,
                    attempts,
                    datetime.now(),
                    original_fields.get("order_id"),
                    original_fields.get("customer_id"),
                    original_fields.get("items"),
                    original_fields.get("total_amount"),
                ),
            )
        print(f"[DLQ] event {event_id} from '{consumer_group}' moved to '{config.DLQ_TABLE}' "
              f"after {attempts} attempts. Reason: {error}")

    def list_items(self, count: int = 50) -> List[Dict[str, Any]]:
        """Read the most recent dead-lettered events (does not consume them)."""
        conn = get_client()
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT * FROM {config.DLQ_TABLE} ORDER BY id DESC LIMIT %s",
                (count,),
            )
            return cur.fetchall()