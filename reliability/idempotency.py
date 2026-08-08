"""
reliability/idempotency.py

Tracks which event_ids a specific consumer group has already successfully
processed, so re-reading the same event (e.g. after a crash-restart)
doesn't do the work twice.

Backed by MySQL (idempotency_store table) so it survives restarts — an
in-memory dict would forget everything the moment the process dies,
defeating the purpose. TTL is emulated with an `expires_at` column since
MySQL has no native key expiry the way Redis does.
"""

from datetime import datetime, timedelta
from typing import Optional

import config
from core.db_client import get_client


class IdempotencyStore:

    def __init__(self, namespace: str, ttl_seconds: int = config.IDEMPOTENCY_TTL_SECONDS):
        self.namespace = namespace  # e.g. "inventory_service" - keeps stores separate per consumer
        self.ttl_seconds = ttl_seconds

    def already_processed(self, event_id: str) -> bool:
        conn = get_client()
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT 1 FROM {config.IDEMPOTENCY_TABLE} "
                f"WHERE namespace=%s AND event_id=%s AND expires_at > NOW()",
                (self.namespace, event_id),
            )
            return cur.fetchone() is not None

    def mark_processed(self, event_id: str, result: str):
        conn = get_client()
        expires_at = datetime.now() + timedelta(seconds=self.ttl_seconds)
        with conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO {config.IDEMPOTENCY_TABLE} (namespace, event_id, result, expires_at) "
                f"VALUES (%s, %s, %s, %s) "
                f"ON DUPLICATE KEY UPDATE result=VALUES(result), expires_at=VALUES(expires_at)",
                (self.namespace, event_id, result, expires_at),
            )

    def get_cached_result(self, event_id: str) -> Optional[str]:
        conn = get_client()
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT result FROM {config.IDEMPOTENCY_TABLE} "
                f"WHERE namespace=%s AND event_id=%s AND expires_at > NOW()",
                (self.namespace, event_id),
            )
            row = cur.fetchone()
            return row["result"] if row else None