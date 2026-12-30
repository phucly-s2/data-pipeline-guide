"""A small SQLite stand-in for BigQuery, so everything runs on one laptop.

Same design as transform.sql: raw JSON is appended to `import`, then the newest
version of each order is merged into `orders`.
"""
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

SCHEMA = """
CREATE TABLE IF NOT EXISTS import (data TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS orders (
  marketplace_code TEXT NOT NULL,
  order_id TEXT NOT NULL,
  order_state TEXT,
  total_price REAL,
  created_date TEXT,
  last_updated_date TEXT,
  imported_at TEXT,
  PRIMARY KEY (marketplace_code, order_id)
);
"""

MERGE = """
WITH typed AS (
  SELECT
    json_extract(data, '$.marketplace_code') AS marketplace_code,
    json_extract(data, '$.order_id') AS order_id,
    json_extract(data, '$.order_state') AS order_state,
    json_extract(data, '$.total_price') AS total_price,
    json_extract(data, '$.created_date') AS created_date,
    json_extract(data, '$.last_updated_date') AS last_updated_date,
    created_at AS imported_at
  FROM import
), ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY marketplace_code, order_id
    ORDER BY last_updated_date DESC, imported_at DESC) AS version
  FROM typed
)
INSERT INTO orders
SELECT marketplace_code, order_id, order_state, total_price,
       created_date, last_updated_date, imported_at
FROM ranked WHERE version = 1
ON CONFLICT (marketplace_code, order_id) DO UPDATE SET
  order_state = excluded.order_state,
  total_price = excluded.total_price,
  last_updated_date = excluded.last_updated_date,
  imported_at = excluded.imported_at
WHERE excluded.last_updated_date >= orders.last_updated_date
"""


def connect(path):
    # Wait up to 30 seconds if another task is writing.
    connection = sqlite3.connect(path, timeout=30)
    connection.executescript(SCHEMA)
    return closing(connection)


def load_rows(rows, path):
    with connect(path) as db, db:
        db.executemany("INSERT INTO import VALUES (:data, :created_at)", rows)


def transform(path):
    with connect(path) as db, db:
        db.execute(MERGE)


def check_freshness(path, marketplaces, now=None, max_age=timedelta(hours=24)):
    """Fail if any marketplace has no recent import. Checks each one separately,
    because one broken API key would be invisible in a total."""
    cutoff = ((now or datetime.now(timezone.utc)) - max_age).isoformat()
    with connect(path) as db:
        fresh = {row[0] for row in db.execute(
            "SELECT DISTINCT json_extract(data, '$.marketplace_code') "
            "FROM import WHERE created_at >= ?", (cutoff,))}
    stale = sorted(set(marketplaces) - fresh)
    if stale:
        raise ValueError(f"No import in the last {max_age} for: {', '.join(stale)}")
