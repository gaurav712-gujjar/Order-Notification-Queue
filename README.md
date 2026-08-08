# Order Notification Queue (MySQL Edition, Windows/uv)

A checkout system decoupled from downstream services (inventory, shipping,
finance) using **MySQL as a message queue** — no Redis, no Docker.
Built-in retry with backoff, idempotency, dead-letter queue (DLQ), and
webhook-level deduplication.

## Architecture

```
                     POST /webhook/order
Checkout  ───────────────────────────────►  webhook/receiver.py
                                                     │
                                                     ▼
                                      MySQL table: orders_stream (the "queue")
                                                     │
                     ┌────────────────────────────────┼────────────────────────────────┐
                     ▼                                ▼                                ▼
       consumers/inventory.py            consumers/shipping.py            consumers/finance.py
       (group: inventory_service)        (group: shipping_service)        (group: finance_service)
                     │                                │                                │
                     └────── all built on consumers/base.py + reliability/* ──────────┘
                                                     │
                                        (on repeated failure)
                                                     ▼
                                       MySQL table: dead_letter_queue
                                                     │
                                                     ▼
                                             tools/view_dlq.py
```

Each consumer polls `orders_stream` independently and tracks its own read
position in `consumer_positions` — so restarting one consumer doesn't
affect the others, and none of them block each other.

## Project structure

```
order_queue/
├── config.py                # ALL settings (MySQL creds, table names, secrets, retry counts)
├── schema.sql                # Run this directly in MySQL to create DB + tables
├── run_all.py                 # Runs webhook + all 3 consumers in ONE process (recommended)
│
├── core/
│   └── db_client.py           # Thread-safe MySQL connections (thread-local for consumers, async pool for webhook)
│
├── reliability/
│   ├── idempotency.py         # IdempotencyStore — prevents double-processing
│   ├── retry.py                # execute_with_retry — exponential backoff (0.5s, 1s, 2s)
│   └── dead_letter.py         # DeadLetterQueue — captures permanently failed events
│
├── webhook/
│   └── receiver.py             # FastAPI app: accepts orders, writes to orders_stream
│
├── consumers/
│   ├── base.py                  # BaseConsumer — shared poll-loop / retry / ack logic
│   ├── inventory.py            # Business logic: reduce stock
│   ├── shipping.py             # Business logic: create shipment (has simulated failures for testing)
│   └── finance.py              # Business logic: record transaction
│
├── tools/
│   ├── init_db.py               # Alternative to schema.sql (creates DB/tables via Python)
│   └── view_dlq.py             # Inspect dead-lettered events
│
└── requirements.txt
```

## 1. Prerequisites

- MySQL Server installed and running locally
- Python via `uv` (this project was set up with `uv init` / `uv add`)

## 2. Configure

Open `config.py` and confirm your MySQL password matches your local setup:

```python
MYSQL_PASSWORD = os.environ.get("MYSQL_PASSWORD", "1234")  # <- your actual MySQL root password
```

> If you'd rather not hardcode it, set an environment variable instead:
> `$env:MYSQL_PASSWORD="1234"` (PowerShell) — the code will pick it up automatically.

## 3. Create the database and tables

Run the SQL schema directly against MySQL (no Python needed for this step):

```bash
mysql -u root -p < schema.sql
```

or from inside the MySQL shell:

```sql
source D:/order_queue/schema.sql;
```

This creates the database `order_queue_demo` and 5 tables: `orders_stream`,
`consumer_positions`, `idempotency_store`, `dead_letter_queue`, `order_dedupe`.

## 4. Install dependencies

```bash
uv add fastapi uvicorn pymysql aiomysql cryptography
```

## 5. Run everything

```bash
uv run python run_all.py
```

This starts the webhook receiver (port 5000) **and** all 3 consumers
(inventory, shipping, finance) as threads — in a single process, single
terminal. No Docker, no `honcho` (which has signal-handling issues on
Windows), no juggling multiple terminal windows.

You should see:

```
Started webhook receiver on port 5000
Started consumer thread: inventory
Started consumer thread: shipping
Started consumer thread: finance
4 thread(s) running. Press Ctrl+C to stop.
[inventory] Consumer group 'inventory_service' ready
[inventory] Listening for new orders...
...
INFO:     Uvicorn running on http://0.0.0.0:5000 (Press CTRL+C to quit)
```

## 6. Test via FastAPI docs (Swagger UI)

Open: **http://localhost:5000/docs**

1. Expand `POST /webhook/order`
2. Click **Try it out**
3. Set header `x-webhook-secret` to: `demo-secret-123`
4. Paste a body, e.g.:

```json
{
  "order_id": "ORD-1001",
  "customer_id": "CUST-55",
  "items": [{"sku": "SKU-1", "qty": 2}],
  "total_amount": 49.98
}
```

5. Click **Execute**

Expected response:

```json
{"status": "queued", "order_id": "ORD-1001", "message_id": 1}
```

Then check the terminal running `run_all.py` — all three consumers should
log that they picked up and processed the event.

## Test scenarios

### ✅ Normal flow
Send any new `order_id` → `202 queued` → all 3 consumer logs show success.

### ✅ Duplicate rejection
Send the exact same `order_id` again → response becomes:
```json
{"status": "duplicate_ignored", "order_id": "..."}
```
(Backed by the `order_dedupe` table with a 1-hour TTL.)

### ✅ Retry + Dead Letter Queue
`consumers/shipping.py` has `SIMULATED_FAILURE_RATE = 0.4` — some orders
fail shipping, retry with backoff (0.5s → 1s → 2s), and either succeed or,
after 3 failed attempts, land in the DLQ:
```
[shipping_service] attempt 1/3 failed: 'Simulated shipping carrier API timeout' -> retrying in 0.5s
...
[DLQ] event ... moved to 'dead_letter_queue' after 3 attempts.
```
Inspect the DLQ any time:
```bash
uv run python -m tools.view_dlq
```

### ✅ Crash recovery
Consumer positions are stored in MySQL, not memory — so a crash or
restart never loses progress or reprocesses old events unnecessarily.
To test:
1. Stop `run_all.py` (close the terminal — `Ctrl+C` can be unreliable with
   threads + uvicorn on Windows).
2. Insert a few orders directly into MySQL (simulating a backlog while
   the workers were down):
```sql
INSERT INTO orders_stream (event_id, order_id, customer_id, items, total_amount, created_at)
VALUES
  (UUID(), '2001', 'CUST-10', '[{"sku":"SKU-2","qty":1}]', '19.99', '2026-08-07'),
  (UUID(), '2002', 'CUST-11', '[{"sku":"SKU-3","qty":3}]', '89.50', '2026-08-07'),
  (UUID(), '2003', 'CUST-12', '[{"sku":"SKU-1","qty":5}]', '120.00', '2026-08-07');
```
3. Restart:
```bash
uv run python run_all.py
```
4. Confirm all 3 backlog orders get picked up and processed automatically.

### ✅ Validation errors
Send an invalid payload (e.g. `"qty": -1`, or missing `order_id`) →
expect a `422 Validation Error` from Pydantic — nothing gets queued.

## Common issues & fixes

| Symptom | Cause | Fix |
|---|---|---|
| `Access denied for user 'root'@'localhost'` | Wrong/missing MySQL password in `config.py` | Set `MYSQL_PASSWORD` to your real MySQL password |
| `Lost connection to MySQL server during query` | Multiple consumer threads sharing one MySQL connection (PyMySQL isn't thread-safe) | Fixed in `core/db_client.py` — each thread now gets its own connection (thread-local) |
| `only one usage of each socket address` (port 5000 in use) | An old process didn't fully exit and is still holding the port | `netstat -ano \| findstr :5000` → note the PID → `taskkill /F /PID <pid>` |
| `401 Unauthorized` on `/webhook/order` | `x-webhook-secret` header missing, blank, or doesn't match `config.WEBHOOK_SECRET` | Re-enter `demo-secret-123` exactly in the Swagger header field |
| `'python' was not found` (Windows Store alias) | Windows redirects `python` to the Store when no real Python is on PATH | Use `uv run python ...`, or disable the Store alias in Settings → Apps → Advanced app settings → App execution aliases |
| Ctrl+C doesn't stop `run_all.py` | Daemon threads + uvicorn sometimes swallow SIGINT on Windows | Close the terminal window directly, or `Get-Process python \| Stop-Process -Force` |

## Adding a new consumer (e.g. loyalty points)

1. Create `consumers/loyalty.py`:
```python
from consumers.base import BaseConsumer
import config

class LoyaltyConsumer(BaseConsumer):
    GROUP_NAME = "loyalty_service"
    CONSUMER_NAME = "loyalty_worker_1"
    LOG_PREFIX = "loyalty"

    def process(self, fields):
        return f"Points awarded for order {fields.get('order_id')}"
```
2. Add it to the `consumers` list in `run_all.py`:
```python
from consumers.loyalty import LoyaltyConsumer
consumers = [
    InventoryConsumer(),
    ShippingConsumer(),
    FinanceConsumer(),
    LoyaltyConsumer(),
]
```
No changes needed to `webhook/receiver.py`, `config.py`, or any other
consumer — that's the whole point of the queue-based design.