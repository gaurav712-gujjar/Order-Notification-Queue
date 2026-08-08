"""
reliability/retry.py

Wraps a consumer's processing function with:
  - an idempotency check (skip if already done)
  - retries with exponential backoff (0.5s, 1s, 2s... by default)
  - dead-lettering if every retry fails
"""

import time
from typing import Callable, Dict, Any

import config
from reliability.idempotency import IdempotencyStore
from reliability.dead_letter import DeadLetterQueue


def execute_with_retry(
    process_fn: Callable[[Dict[str, Any]], str],
    consumer_group: str,
    event_id: str,
    fields: Dict[str, Any],
    dlq: DeadLetterQueue,
    idempotency: IdempotencyStore,
    max_retries: int = config.MAX_RETRIES,
    base_backoff: float = config.BASE_BACKOFF_SECONDS,
) -> Dict[str, Any]:
    if idempotency.already_processed(event_id):
        cached = idempotency.get_cached_result(event_id)
        print(f"[{consumer_group}] event {event_id} already processed before, skipping. ({cached})")
        return {"status": "already_processed", "output": cached}

    last_error = None
    for attempt in range(1, max_retries + 1):
        try:
            result_text = process_fn(fields)
            idempotency.mark_processed(event_id, result_text)
            print(f"[{consumer_group}] attempt {attempt}/{max_retries} succeeded for event {event_id}")
            return {"status": "success", "output": result_text, "attempts": attempt}
        except Exception as e:
            last_error = str(e)
            wait_time = base_backoff * (2 ** (attempt - 1))
            print(f"[{consumer_group}] attempt {attempt}/{max_retries} failed: '{last_error}' "
                  f"-> retrying in {wait_time}s")
            if attempt < max_retries:
                time.sleep(wait_time)

    dlq.add(consumer_group, event_id, fields, last_error, max_retries)
    return {"status": "dead_lettered", "error": last_error, "attempts": max_retries}