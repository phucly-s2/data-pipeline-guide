"""A pretend marketplace API with made-up orders, so the pipeline runs without keys.

One order is created every 2 hours. Its status depends on its age, so statuses
change over time just like real orders, including a late cancellation on day 5.
"""
import json
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

ISO = "%Y-%m-%dT%H:%M:%SZ"
MARKETPLACES = ("market_a", "market_b")
ORDER_EVERY = timedelta(hours=2)
HISTORY = timedelta(days=30)


def build_order(number, now):
    created = datetime.fromtimestamp(number * ORDER_EVERY.total_seconds(), timezone.utc)
    steps = [(timedelta(0), "WAITING_ACCEPTANCE"), (timedelta(hours=6), "SHIPPING")]
    if number % 10 == 0:
        steps.append((timedelta(days=5), "CANCELED"))
    else:
        steps.append((timedelta(days=2), "SHIPPED"))
    age, state = [step for step in steps if created + step[0] <= now][-1]
    quantity = number % 3 + 1
    return {
        "order_id": f"{number}-A",
        "order_state": state,
        "created_date": created.strftime(ISO),
        "last_updated_date": (created + age).strftime(ISO),
        "total_price": round(19.99 * quantity, 2),
        "order_lines": [{"order_line_id": f"{number}-A-1", "quantity": quantity}],
    }


def find_orders(start, end, now):
    newest = int(now.timestamp() // ORDER_EVERY.total_seconds())
    oldest = newest - int(HISTORY / ORDER_EVERY)
    orders = [build_order(number, now) for number in range(oldest, newest + 1)]
    return [order for order in orders if start <= order["last_updated_date"] <= end]


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/health":
            return self.reply(200, {"status": "ok"})
        if url.path not in [f"/{name}/api/orders" for name in MARKETPLACES]:
            return self.reply(404, {"message": "Not found"})
        if not self.headers.get("Authorization"):
            return self.reply(401, {"message": "Missing API key"})
        query = {key: values[0] for key, values in parse_qs(url.query).items()}
        orders = find_orders(query["start_update_date"], query["end_update_date"],
                             datetime.now(timezone.utc))
        offset, size = int(query["offset"]), int(query["max"])
        self.reply(200, {"orders": orders[offset:offset + size], "total_count": len(orders)})


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
