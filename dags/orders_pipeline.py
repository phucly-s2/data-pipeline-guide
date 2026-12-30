"""Airflow DAG: extract and load each marketplace, then transform, then check."""
import os
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task

MARKETPLACES = ["market_a", "market_b"]
LOOKBACK = timedelta(days=14)


@dag(
    schedule="0 6,18 * * *",  # 06:00 and 18:00 UTC
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,  # don't run every missed schedule since start_date
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=1)},
)
def orders_pipeline():
    @task
    def extract_and_load(marketplace):
        import local_warehouse
        import pipeline

        now = datetime.now(timezone.utc)
        orders = pipeline.fetch_orders(
            f"{os.environ['API_BASE_URL']}/{marketplace}", os.environ["API_KEY"],
            now - LOOKBACK, now)
        rows = pipeline.to_rows(orders, marketplace, now)
        local_warehouse.load_rows(rows, os.environ["WAREHOUSE_PATH"])
        # Return a count, never the orders: Airflow stores what a task returns.
        return len(rows)

    @task
    def transform():
        import local_warehouse
        local_warehouse.transform(os.environ["WAREHOUSE_PATH"])

    @task
    def check_freshness():
        import local_warehouse
        local_warehouse.check_freshness(os.environ["WAREHOUSE_PATH"], MARKETPLACES)

    # expand() creates one task per marketplace, so one failure doesn't stop the other.
    extract_and_load.expand(marketplace=MARKETPLACES) >> transform() >> check_freshness()


orders_pipeline()
