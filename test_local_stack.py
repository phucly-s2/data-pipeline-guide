import tempfile
import threading
import unittest
import urllib.error
from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from sqlite3 import connect

import fake_api
import local_warehouse
import pipeline

NOW = datetime(2026, 12, 15, 12, tzinfo=timezone.utc)


def row(state, updated, marketplace="market_a", loaded=NOW):
    order = {"order_id": "1-A", "order_state": state, "last_updated_date": updated}
    return pipeline.to_rows([order], marketplace, loaded)


class WarehouseTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "warehouse.db")

    def query(self, sql):
        with closing(connect(self.path)) as db:
            return db.execute(sql).fetchall()

    def test_newest_version_wins_in_any_order(self):
        local_warehouse.load_rows(row("CANCELED", "2026-12-14T00:00:00Z"), self.path)
        local_warehouse.transform(self.path)
        local_warehouse.load_rows(row("SHIPPING", "2026-12-10T00:00:00Z"), self.path)
        local_warehouse.transform(self.path)
        self.assertEqual(self.query("SELECT order_state FROM orders"), [("CANCELED",)])

    def test_running_twice_changes_nothing(self):
        local_warehouse.load_rows(row("SHIPPING", "2026-12-10T00:00:00Z") * 2, self.path)
        local_warehouse.transform(self.path)
        first = self.query("SELECT * FROM orders")
        local_warehouse.transform(self.path)
        self.assertEqual(self.query("SELECT * FROM orders"), first)
        self.assertEqual(len(first), 1)

    def test_same_order_id_in_two_marketplaces_is_two_orders(self):
        for marketplace in ("market_a", "market_b"):
            local_warehouse.load_rows(row("SHIPPING", "2026-12-10T00:00:00Z", marketplace), self.path)
        local_warehouse.transform(self.path)
        self.assertEqual(self.query("SELECT COUNT(*) FROM orders"), [(2,)])

    def test_freshness_names_the_stale_marketplace(self):
        local_warehouse.load_rows(row("SHIPPING", "2026-12-10T00:00:00Z"), self.path)
        local_warehouse.load_rows(
            row("SHIPPING", "2026-12-10T00:00:00Z", "market_b", NOW - timedelta(days=2)), self.path)
        local_warehouse.check_freshness(self.path, ["market_a"], NOW)
        with self.assertRaisesRegex(ValueError, "for: market_b$"):
            local_warehouse.check_freshness(self.path, ["market_a", "market_b"], NOW)


class FakeApiTest(unittest.TestCase):
    def setUp(self):
        fake_api.Handler.log_message = lambda *args: None
        server = ThreadingHTTPServer(("127.0.0.1", 0), fake_api.Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{server.server_port}/market_a"

    def test_pipeline_reads_several_pages(self):
        now = datetime.now(timezone.utc)
        orders = list(pipeline.fetch_orders(self.url, "key", now - timedelta(days=14), now))
        self.assertGreater(len(orders), pipeline.PAGE_SIZE)
        self.assertEqual(len({order["order_id"] for order in orders}), len(orders))

    def test_missing_key_is_rejected(self):
        with self.assertRaises(urllib.error.HTTPError) as caught:
            list(pipeline.fetch_orders(self.url, "", NOW, NOW))
        self.assertEqual(caught.exception.code, 401)
        caught.exception.close()

    def test_order_is_cancelled_late(self):
        number = 10 * int(NOW.timestamp() // (10 * fake_api.ORDER_EVERY.total_seconds()))
        created = datetime.fromtimestamp(number * fake_api.ORDER_EVERY.total_seconds(), timezone.utc)
        states = [fake_api.build_order(number, created + timedelta(days=days))["order_state"]
                  for days in (0, 1, 4, 5)]
        self.assertEqual(states, ["WAITING_ACCEPTANCE", "SHIPPING", "SHIPPING", "CANCELED"])


if __name__ == "__main__":
    unittest.main()
