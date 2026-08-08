"""
tools/view_dlq.py — inspect dead-lettered events.

Run with: python3 -m tools.view_dlq
"""

from reliability.dead_letter import DeadLetterQueue


def main():
    dlq = DeadLetterQueue()
    entries = dlq.list_items(count=50)

    if not entries:
        print("DLQ is empty — nothing has failed permanently. Good sign.")
        return

    print(f"Found {len(entries)} dead-lettered event(s):\n")
    for row in entries:
        print(f"- DLQ id: {row['id']}")
        print(f"    original_event_id: {row['original_event_id']}")
        print(f"    failed in:         {row['consumer_group']}")
        print(f"    order_id:          {row['orig_order_id']}")
        print(f"    attempts:          {row['attempts']}")
        print(f"    error:             {row['error']}")
        print(f"    failed_at:         {row['failed_at']}")
        print()


if __name__ == "__main__":
    main()