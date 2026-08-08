"""
webhook/receiver.py — the ONLY job of this module is:
  1. Accept an order event from the checkout system (via HTTP POST)
  2. Validate it (Pydantic does this automatically from the type hints below)
  3. Insert it into the orders_stream MySQL table (the queue) — using an
     ASYNC MySQL pool (aiomysql) so this doesn't block other incoming
     requests while waiting on the database
  4. Return fast (no heavy work here!)

Run with:
    uvicorn webhook.receiver:app --port 5000
or:
    python3 -m webhook.receiver
"""

import json
import time
import uuid
from datetime import datetime, timedelta
from typing import List, Optional

import uvicorn
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

import config
from core.db_client import get_async_pool

app = FastAPI(title="Order Webhook Receiver")


class OrderItem(BaseModel):
    sku: str
    qty: int = Field(gt=0)


class OrderPayload(BaseModel):
    order_id: str
    customer_id: Optional[str] = ""
    items: List[OrderItem] = []
    total_amount: float = 0.0


@app.post("/webhook/order", status_code=202)
async def receive_order(payload: OrderPayload, x_webhook_secret: Optional[str] = Header(None)):
    if x_webhook_secret != config.WEBHOOK_SECRET:
        raise HTTPException(status_code=401, detail="unauthorized")

    pool = await get_async_pool()
    order_id = payload.order_id

    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            # --- Idempotency check (dedupe webhook retries at the door) ---
            await cur.execute(
                f"DELETE FROM {config.DEDUPE_TABLE} WHERE order_id=%s AND expires_at < NOW()",
                (order_id,),
            )
            try:
                expires_at = datetime.now() + timedelta(seconds=config.ORDER_DEDUPE_TTL_SECONDS)
                await cur.execute(
                    f"INSERT INTO {config.DEDUPE_TABLE} (order_id, expires_at) VALUES (%s, %s)",
                    (order_id, expires_at),
                )
            except Exception:
                return {"status": "duplicate_ignored", "order_id": order_id}

            # --- Push event onto the queue ---
            event_id = str(uuid.uuid4())
            items_json = json.dumps([item.model_dump() for item in payload.items])
            await cur.execute(
                f"INSERT INTO {config.ORDERS_TABLE} "
                f"(event_id, order_id, customer_id, items, total_amount, created_at) "
                f"VALUES (%s, %s, %s, %s, %s, %s)",
                (
                    event_id,
                    order_id,
                    payload.customer_id or "",
                    items_json,
                    str(payload.total_amount),
                    str(time.time()),
                ),
            )
            message_id = cur.lastrowid

    return {"status": "queued", "order_id": order_id, "message_id": message_id}


@app.get("/health")
async def health():
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run("webhook.receiver:app", host="0.0.0.0", port=config.WEBHOOK_PORT, reload=False)