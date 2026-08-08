"""
tools/init_db.py — creates the database (if missing) and all tables.

Run this ONCE before starting anything else:
    python3 -m tools.init_db
"""

import pymysql

import config


def main():
    # Connect without selecting a database yet, so we can create it.
    conn = pymysql.connect(
        host=config.MYSQL_HOST,
        port=config.MYSQL_PORT,
        user=config.MYSQL_USER,
        password=config.MYSQL_PASSWORD,
        autocommit=True,
    )
    with conn.cursor() as cur:
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {config.MYSQL_DATABASE}")
    conn.close()

    conn = pymysql.connect(
        host=config.MYSQL_HOST,
        port=config.MYSQL_PORT,
        user=config.MYSQL_USER,
        password=config.MYSQL_PASSWORD,
        database=config.MYSQL_DATABASE,
        autocommit=True,
    )
    with conn.cursor() as cur:
        # The queue itself — replaces the Redis Stream "orders".
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {config.ORDERS_TABLE} (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                event_id VARCHAR(64) NOT NULL,
                order_id VARCHAR(64) NOT NULL,
                customer_id VARCHAR(64),
                items JSON,
                total_amount VARCHAR(32),
                created_at VARCHAR(32)
            ) ENGINE=InnoDB
        """)

        # Each consumer group's read position — replaces Redis consumer
        # groups' built-in cursor tracking.
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {config.POSITIONS_TABLE} (
                group_name VARCHAR(64) PRIMARY KEY,
                last_id BIGINT NOT NULL DEFAULT 0
            ) ENGINE=InnoDB
        """)

        # Per-consumer-group idempotency — replaces idempotency:<ns>:<id> keys.
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {config.IDEMPOTENCY_TABLE} (
                namespace VARCHAR(64) NOT NULL,
                event_id VARCHAR(64) NOT NULL,
                result TEXT,
                expires_at DATETIME NOT NULL,
                PRIMARY KEY (namespace, event_id)
            ) ENGINE=InnoDB
        """)

        # Dead letter queue — replaces the Redis Stream "orders:dlq".
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {config.DLQ_TABLE} (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                original_event_id VARCHAR(64),
                consumer_group VARCHAR(64),
                error TEXT,
                attempts INT,
                failed_at DATETIME,
                orig_order_id VARCHAR(64),
                orig_customer_id VARCHAR(64),
                orig_items JSON,
                orig_total_amount VARCHAR(32)
            ) ENGINE=InnoDB
        """)

        # Webhook-level dedupe — replaces the order_seen:<order_id> SETNX key.
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {config.DEDUPE_TABLE} (
                order_id VARCHAR(64) PRIMARY KEY,
                expires_at DATETIME NOT NULL
            ) ENGINE=InnoDB
        """)

    conn.close()
    print(f"Database '{config.MYSQL_DATABASE}' and all tables are ready.")


if __name__ == "__main__":
    main()