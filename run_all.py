"""
run_all.py — runs the webhook receiver AND every consumer in one process.
No honcho, no multiple terminals. Works reliably on Windows.

Run with:
    uv run python run_all.py

To add a new consumer (e.g. loyalty), import it and add it to the
`consumers` list below.
"""

import threading
import uvicorn

import config
from webhook.receiver import app as webhook_app
from consumers.inventory import InventoryConsumer
from consumers.shipping import ShippingConsumer
from consumers.finance import FinanceConsumer

consumers = [
    InventoryConsumer(),
    ShippingConsumer(),
    FinanceConsumer(),
    # LoyaltyConsumer(),  # <- add new consumers here
]


def run_webhook():
    uvicorn.run(webhook_app, host="0.0.0.0", port=config.WEBHOOK_PORT, reload=False)


def main():
    threads = []

    t = threading.Thread(target=run_webhook, name="webhook", daemon=True)
    t.start()
    threads.append(t)
    print(f"Started webhook receiver on port {config.WEBHOOK_PORT}")

    for c in consumers:
        t = threading.Thread(target=c.run, name=c.LOG_PREFIX, daemon=True)
        t.start()
        threads.append(t)
        print(f"Started consumer thread: {c.LOG_PREFIX}")

    print(f"\n{len(threads)} thread(s) running. Press Ctrl+C to stop.\n")

    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        print("\nShutting down...")


if __name__ == "__main__":
    main()