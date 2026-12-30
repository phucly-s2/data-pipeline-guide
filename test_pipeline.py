import io
import json
import unittest
import urllib.error
from datetime import datetime, timezone
from unittest import mock
from urllib.parse import parse_qs, urlparse

import pipeline

START = datetime(2026, 12, 1, tzinfo=timezone.utc)
END = datetime(2026, 12, 15, tzinfo=timezone.utc)


def fake_api(total, calls):
    def get(url, _key):
        query = parse_qs(urlparse(url).query)
        calls.append(query)
        offset = int(query["offset"][0])
        ids = range(offset, min(offset + pipeline.PAGE_SIZE, total))
        return {"orders": [{"order_id": f"{i}-A"} for i in ids]}
    return get


class PipelineTest(unittest.TestCase):
    def test_reads_every_page_once(self):
        for total, pages in [(0, 1), (99, 1), (100, 2), (250, 3)]:
            calls = []
            orders = list(pipeline.fetch_orders("https://x", "k", START, END, fake_api(total, calls)))
            self.assertEqual(len({o["order_id"] for o in orders}), total)
            self.assertEqual(len(calls), pages)

    def test_filters_on_update_date(self):
        calls = []
        list(pipeline.fetch_orders("https://x", "k", START, END, fake_api(1, calls)))
        self.assertEqual(calls[0]["start_update_date"], ["2026-12-01T00:00:00Z"])

    def test_nested_json_survives(self):
        order = {"order_id": "1-A", "order_lines": [{"promotions": [{"deduced_amount": 2.5}]}]}
        row = pipeline.to_rows([order], "market_b", END)[0]
        self.assertEqual(json.loads(row["data"]), {**order, "marketplace_code": "market_b"})

    def test_429_is_retried_but_401_is_not(self):
        def error(code):
            return urllib.error.HTTPError("https://x", code, "err", {"Retry-After": "7"}, None)
        with mock.patch("time.sleep") as sleep, mock.patch("urllib.request.urlopen") as urlopen:
            urlopen.side_effect = [error(429), io.BytesIO(b'{"orders": []}')]
            self.assertEqual(pipeline.http_get("https://x", "k"), {"orders": []})
            sleep.assert_called_once_with(7)
            urlopen.side_effect = [error(401)]
            with self.assertRaises(urllib.error.HTTPError):
                pipeline.http_get("https://x", "k")


if __name__ == "__main__":
    unittest.main()
