"""Practice Mirakl orders -> BigQuery ingest.

Extract orders updated in the last N days, keep each as raw JSON, append to an
`import` table. Typing and de-duplication happen later, in SQL (transform.sql).
"""
import argparse
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

PAGE_SIZE = 100
MAX_TRIES = 5
ISO = "%Y-%m-%dT%H:%M:%SZ"


def http_get(url, api_key):
    """GET JSON, retrying only on errors that can fix themselves."""
    request = urllib.request.Request(
        url, headers={"Authorization": api_key, "Accept": "application/json"})
    for attempt in range(1, MAX_TRIES + 1):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            retryable = error.code == 429 or error.code >= 500
            if not retryable or attempt == MAX_TRIES:
                raise
            retry_after = error.headers.get("Retry-After") or ""
            time.sleep(int(retry_after) if retry_after.isdigit() else 2 ** attempt)


def fetch_orders(base_url, api_key, start, end, get=http_get):
    """Yield every order updated between start and end, page by page."""
    offset = 0
    while True:
        query = urllib.parse.urlencode({
            "start_update_date": start.strftime(ISO),
            "end_update_date": end.strftime(ISO),
            "max": PAGE_SIZE,
            "offset": offset,
        })
        orders = get(f"{base_url}/api/orders?{query}", api_key)["orders"]
        yield from orders
        if len(orders) < PAGE_SIZE:
            return
        offset += PAGE_SIZE


def to_rows(orders, marketplace_code, loaded_at):
    """Wrap each order as one import row; the payload itself is untouched."""
    return [{
        "data": json.dumps({**order, "marketplace_code": marketplace_code}),
        "created_at": loaded_at.isoformat(),
    } for order in orders]


def load_rows(rows, table):
    from google.cloud import bigquery  # only needed for a real load
    client = bigquery.Client()
    client.load_table_from_json(rows, table, job_config=bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        # An explicit schema means an empty or odd batch can't change the table.
        schema=[bigquery.SchemaField("data", "STRING"),
                bigquery.SchemaField("created_at", "TIMESTAMP")],
    )).result()  # .result() waits, and raises if the job failed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--marketplace", required=True, help="e.g. market_a")
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--table", help="project.dataset.import")
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if not args.dry_run and not args.table:
        parser.error("--table is required unless --dry-run is set")

    end = datetime.now(timezone.utc)
    orders = list(fetch_orders(args.base_url, os.environ["MIRAKL_API_KEY"],
                               end - timedelta(days=args.days), end))
    rows = to_rows(orders, args.marketplace, end)
    # Log counts only: orders contain customer names, emails and addresses.
    print(f"{args.marketplace}: fetched {len(rows)} orders")
    if rows and not args.dry_run:
        load_rows(rows, args.table)
        print(f"{args.marketplace}: loaded {len(rows)} rows")


if __name__ == "__main__":
    main()
