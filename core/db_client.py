"""
core/db_client.py — shared MySQL connections for the whole project.

get_client() gives each THREAD its own PyMySQL connection (thread-local
storage). PyMySQL connections are not thread-safe, so sharing one
connection object across inventory/shipping/finance threads causes
"Lost connection to MySQL server during query" errors. Each thread
opens its own connection once, then reuses it on every call.

get_async_pool() — ASYNC pool (aiomysql), used by the FastAPI webhook
receiver, so a slow MySQL call doesn't block the event loop.
"""

import threading

import pymysql
import pymysql.cursors
import aiomysql

import config

_local = threading.local()
_async_pool = None


def get_client() -> pymysql.connections.Connection:
    """Returns a MySQL connection specific to the CURRENT thread,
    creating it on first use in that thread. Reconnects automatically
    if the connection has dropped (e.g. MySQL restarted, or it timed
    out during an idle poll loop).
    """
    client = getattr(_local, "client", None)
    if client is None:
        client = pymysql.connect(
            host=config.MYSQL_HOST,
            port=config.MYSQL_PORT,
            user=config.MYSQL_USER,
            password=config.MYSQL_PASSWORD,
            database=config.MYSQL_DATABASE,
            cursorclass=pymysql.cursors.DictCursor,
            autocommit=True,
        )
        _local.client = client
    else:
        client.ping(reconnect=True)
    return client


async def get_async_pool() -> aiomysql.Pool:
    """Returns a shared ASYNC connection pool, creating it on first use."""
    global _async_pool
    if _async_pool is None:
        _async_pool = await aiomysql.create_pool(
            host=config.MYSQL_HOST,
            port=config.MYSQL_PORT,
            user=config.MYSQL_USER,
            password=config.MYSQL_PASSWORD,
            db=config.MYSQL_DATABASE,
            autocommit=True,
            cursorclass=aiomysql.cursors.DictCursor,
        )
    return _async_pool