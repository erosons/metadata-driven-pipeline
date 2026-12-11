"""A local REST API that behaves like a typical partner orders API.

- GET /v2/orders?page=N&page_size=M   paginated JSON, needs the X-API-Key header
- GET /health                         no auth, for readiness checks

Run it:
    python simulators/mock_api.py                    # http://127.0.0.1:8765
    python simulators/mock_api.py --bad-rows 4       # inject defects for the quality gate
    SIM_API_KEY=my-key python simulators/mock_api.py # change the expected key

Only the standard library is used, so it runs anywhere Python does.
"""
import argparse
import json
import os
import random
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

DEFAULT_KEY = "demo-key-123"


def make_orders(count: int = 250, bad_rows: int = 0, seed: int = 7) -> list[dict]:
    rng = random.Random(seed)
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    orders = [{
        "order_id": f"PO-{i:05d}",
        "customer": {"id": f"C{rng.randint(1, 60):06d}", "region": rng.choice(["NA", "EU", "APAC"])},
        "amount": round(rng.uniform(10, 2500), 2),
        "currency": "USD",
        "status": rng.choice(["placed", "shipped", "delivered"]),
        "created_at": (start + timedelta(minutes=37 * i)).isoformat(),
    } for i in range(1, count + 1)]
    for i, idx in enumerate(rng.sample(range(count), bad_rows)):  # deterministic defects
        if i % 2 == 0:
            orders[idx]["amount"] = -orders[idx]["amount"]
        else:
            orders[idx]["created_at"] = "not-a-date"
    return orders


def make_handler(orders: list[dict], api_key: str):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, body: dict):
            payload = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            url = urlparse(self.path)
            if url.path == "/health":
                return self._send(200, {"status": "ok"})
            if url.path != "/v2/orders":
                return self._send(404, {"error": "not found"})
            if self.headers.get("X-API-Key") != api_key:
                return self._send(401, {"error": "missing or invalid X-API-Key"})
            qs = parse_qs(url.query)
            try:
                page = int(qs.get("page", ["1"])[0])
                size = min(int(qs.get("page_size", ["100"])[0]), 500)
            except ValueError:
                return self._send(400, {"error": "page and page_size must be integers"})
            start = (page - 1) * size
            chunk = orders[start:start + size]
            has_more = start + size < len(orders)
            base = f"http://{self.headers.get('Host')}/v2/orders"
            self._send(200, {
                "data": chunk,
                "links": {"next": f"{base}?page={page + 1}&page_size={size}" if has_more else None},
                "meta": {"page": page, "page_size": size, "total": len(orders)},
            })

        def log_message(self, fmt, *args):  # keep test output quiet
            if os.environ.get("SIM_VERBOSE"):
                super().log_message(fmt, *args)

    return Handler


def create_server(host: str = "127.0.0.1", port: int = 8765, bad_rows: int = 0,
                  api_key: str | None = None) -> ThreadingHTTPServer:
    key = api_key or os.environ.get("SIM_API_KEY", DEFAULT_KEY)
    return ThreadingHTTPServer((host, port), make_handler(make_orders(bad_rows=bad_rows), key))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--bad-rows", type=int, default=0)
    args = parser.parse_args()
    server = create_server(args.host, args.port, args.bad_rows)
    key = os.environ.get("SIM_API_KEY", DEFAULT_KEY)
    print(f"Mock orders API on http://{args.host}:{args.port}/v2/orders  (X-API-Key: {key}, "
          f"250 orders, {args.bad_rows} bad rows). Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
