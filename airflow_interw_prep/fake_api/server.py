"""
A tiny fake "third-party API" for the api_to_s3_lake DAG. Standard library only.

It imitates three different vendors, each with its own shape, which is what
makes real API ingestion annoying:

  GET /v1/orders?updated_since=ISO&updated_until=ISO&page=N   (paginated, incremental)
  GET /v2/customers?page=N                                    (paginated, full snapshot)
  GET /latest?date=YYYY-MM-DD                                 (one object, not a list)
  GET /v3/inventory?batch=ID                                  (partner API for the on-call agent demo)

On-call demo ("incidents"): the eval generator can make /v3/inventory fail for a given
batch a fixed number of times, then recover, like a real flaky partner API:
  POST /admin/incidents  {"batch": "eval_ab12", "failures": 2, "mode": "503"|"429"|"timeout"}
The DAG code stays clean (it only calls the API), so the failure has to be diagnosed from
logs and evidence, not from reading an "inject failure" flag in the code.

Realistic annoyances on purpose:
  * every request needs the header  X-API-Key: demo-key  (else 401)
  * FAIL_RATE (default 5%) of requests return 503 -> exercises retries
  * an order can appear twice (it was updated later) -> transform must dedupe
  * data is deterministic per day (seeded RNG), so re-runs see the same data

Try it from your laptop:
  curl -H "X-API-Key: demo-key" "localhost:8008/v2/customers?page=1"
"""
import json
import os
import random
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

API_KEY = os.environ.get("API_KEY", "demo-key")
FAIL_RATE = float(os.environ.get("FAIL_RATE", "0.05"))
PAGE_SIZE = 100
INCIDENTS: dict[str, dict] = {}   # batch -> {"remaining": int, "mode": str}
CURRENCIES = ["USD", "EUR", "GBP", "MXN"]
COUNTRIES = ["US", "DE", "GB", "MX", "FR"]


def customers() -> list[dict]:
    rng = random.Random("customers")
    return [
        {
            "customer_id": f"C{i:04d}",
            "name": f"Customer {i}",
            "country": rng.choice(COUNTRIES),
            "signup_date": str(date(2025, 1, 1) + timedelta(days=rng.randint(0, 600))),
        }
        for i in range(1, 251)
    ]


def orders_for_day(day: date) -> list[dict]:
    """~300-400 orders per day, plus a few that get updated again later that day."""
    rng = random.Random(f"orders-{day}")
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    out = []
    for i in range(rng.randint(300, 400)):
        ts = start + timedelta(seconds=rng.randint(0, 86_000))
        order = {
            "order_id": f"O{day:%Y%m%d}-{i:05d}",
            "customer_id": f"C{rng.randint(1, 250):04d}",
            "currency": rng.choice(CURRENCIES),
            "amount": round(rng.uniform(5, 500), 2),
            "status": "created",
            "updated_at": ts.isoformat(),
        }
        out.append(order)
        if rng.random() < 0.05:  # later update of the same order -> duplicate id
            out.append({**order, "status": "shipped", "updated_at": (ts + timedelta(minutes=30)).isoformat()})
    return sorted(out, key=lambda o: o["updated_at"])


def fx_rates(day: date) -> dict:
    rng = random.Random(f"fx-{day}")
    return {
        "base": "USD",
        "date": str(day),
        # how many USD one unit of the currency is worth
        "usd_per_unit": {
            "USD": 1.0,
            "EUR": round(1.08 + rng.uniform(-0.02, 0.02), 4),
            "GBP": round(1.27 + rng.uniform(-0.02, 0.02), 4),
            "MXN": round(0.058 + rng.uniform(-0.002, 0.002), 5),
        },
    }


def paginate(items: list, page: int) -> dict:
    chunk = items[(page - 1) * PAGE_SIZE: page * PAGE_SIZE]
    has_more = page * PAGE_SIZE < len(items)
    return {"data": chunk, "page": page, "next_page": page + 1 if has_more else None}


class Handler(BaseHTTPRequestHandler):
    def _send(self, status: int, body: dict):
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self):
        url = urlparse(self.path)
        if url.path != "/admin/incidents":
            return self._send(404, {"error": f"unknown path {url.path}"})
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        INCIDENTS[body["batch"]] = {"remaining": int(body.get("failures", 1)),
                                    "mode": body.get("mode", "503")}
        return self._send(200, {"ok": True, "incident": INCIDENTS[body["batch"]]})

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}

        if url.path == "/health":
            return self._send(200, {"ok": True})
        if self.headers.get("X-API-Key") != API_KEY:
            return self._send(401, {"error": "missing or invalid X-API-Key"})

        if url.path == "/v3/inventory":
            incident = INCIDENTS.get(q.get("batch", ""))
            if incident and incident["remaining"] > 0:
                incident["remaining"] -= 1
                if incident["mode"] == "429":
                    return self._send(429, {"error": "rate limit exceeded, retry later"})
                if incident["mode"] == "timeout":
                    import time
                    time.sleep(12)                      # longer than the client's timeout
                return self._send(503, {"error": "upstream partner unavailable"})
            rng = random.Random(f"inventory-{q.get('batch', '')}")
            items = [{"sku": f"SKU{i:04d}", "on_hand": rng.randint(0, 500)} for i in range(1, 121)]
            return self._send(200, {"batch": q.get("batch"), "data": items})

        if random.random() < FAIL_RATE:
            return self._send(503, {"error": "temporarily unavailable, retry"})

        page = int(q.get("page", 1))

        if url.path == "/v1/orders":
            since = datetime.fromisoformat(q["updated_since"])
            until = datetime.fromisoformat(q["updated_until"])
            day, rows = since.date(), []
            while day <= until.date():
                rows += [o for o in orders_for_day(day)
                         if since <= datetime.fromisoformat(o["updated_at"]) < until]
                day += timedelta(days=1)
            return self._send(200, paginate(rows, page))

        if url.path == "/v2/customers":
            return self._send(200, paginate(customers(), page))

        if url.path == "/latest":
            return self._send(200, fx_rates(date.fromisoformat(q.get("date", str(date.today())))))

        return self._send(404, {"error": f"unknown path {url.path}"})

    def log_message(self, fmt, *args):  # one compact line per request
        print(f"{self.command} {self.path} -> {args[1] if len(args) > 1 else ''}", flush=True)


if __name__ == "__main__":
    print(f"fake API on :8000 (FAIL_RATE={FAIL_RATE})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
