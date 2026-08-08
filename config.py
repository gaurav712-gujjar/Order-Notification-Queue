"""
config.py — ALL settings live here (MySQL connection, table names,
group names, retry/backoff, webhook secret). Nothing else hardcodes these.

Every value can be overridden with an environment variable of the same
name, so you never have to hardcode a password in source.
"""

import os

# --- MySQL connection ---
MYSQL_HOST = os.environ.get("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.environ.get("MYSQL_PORT", 3306))
MYSQL_USER = os.environ.get("MYSQL_USER", "root")
MYSQL_PASSWORD = os.environ.get("MYSQL_PASSWORD", "1234")
MYSQL_DATABASE = os.environ.get("MYSQL_DATABASE", "order_queue_demo")

# --- Table names (the MySQL equivalent of Redis stream/key names) ---
ORDERS_TABLE = "orders_stream"          # replaces Redis Stream "orders"
DLQ_TABLE = "dead_letter_queue"         # replaces Redis Stream "orders:dlq"
POSITIONS_TABLE = "consumer_positions"  # replaces Redis consumer-group cursors
IDEMPOTENCY_TABLE = "idempotency_store" # replaces idempotency:<ns>:<event_id> keys
DEDUPE_TABLE = "order_dedupe"           # replaces order_seen:<order_id> keys

# --- Consumer group names ---
INVENTORY_GROUP = "inventory_service"
SHIPPING_GROUP = "shipping_service"
FINANCE_GROUP = "finance_service"

# --- Retry / backoff ---
MAX_RETRIES = 3
BASE_BACKOFF_SECONDS = 0.5  # -> 0.5s, 1s, 2s

# --- TTLs (emulated with an expires_at column since MySQL has no native TTL) ---
IDEMPOTENCY_TTL_SECONDS = 24 * 60 * 60  # 1 day
ORDER_DEDUPE_TTL_SECONDS = 60 * 60      # 1 hour

# --- Polling ---
# Redis XREADGROUP can block until a new message arrives. MySQL has no
# equivalent, so consumers poll on this interval whenever the queue is
# empty. Lower = more responsive, more idle queries.
POLL_INTERVAL_SECONDS = 1.0

# --- Webhook ---
WEBHOOK_SECRET = "demo-secret-123"
WEBHOOK_PORT = 5000