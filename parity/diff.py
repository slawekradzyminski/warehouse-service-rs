#!/usr/bin/env python3
"""Sends the same requests to the Java and the Rust warehouse-service of the parity stacks
(parity/compose.yml) and diffs status, content type and JSON body.

Each stack has its own backend with the same seed data, so ids line up; values that differ by
nature (timestamps, generated ids, request ids) are normalised before comparing. Exits 1 when
any case differs.

    docker compose -p warehouse-rs-check -f parity/compose.yml up -d --wait
    python3 parity/diff.py
"""

import json
import re
import sys
import urllib.error
import urllib.request
import uuid

STACKS = {
    "java": {"backend": "http://127.0.0.1:15001", "warehouse": "http://127.0.0.1:15003"},
    "rust": {"backend": "http://127.0.0.1:15101", "warehouse": "http://127.0.0.1:15103"},
}
BACKEND_TOKEN = "parity-backend-service-token"
USERS = {"admin": "LocalDemoAdmin123!", "warehouse": "warehouse", "client": "client"}

TIMESTAMP = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d(\.\d+)?)?([+-]\d\d:\d\d|Z)?$")
UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def call(method, url, body=None, headers=None, raw=None):
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    request = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    if body is not None and raw is None:
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.headers.get("Content-Type"), response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.headers.get("Content-Type"), error.read()


def login(stack, user):
    status, _, body = call("POST", STACKS[stack]["backend"] + "/api/v1/users/signin",
                           {"username": user, "password": USERS[user]})
    if status != 200:
        raise SystemExit(f"{stack}: sign-in of {user} failed with {status}: {body[:200]}")
    data = json.loads(body)
    return data.get("token") or data.get("accessToken")


def normalise(value, key=None):
    if isinstance(value, dict):
        return {k: normalise(v, k) for k, v in value.items()}
    if isinstance(value, list):
        return [normalise(v) for v in value]
    if isinstance(value, str):
        if TIMESTAMP.match(value):
            return "<timestamp>"
        if UUID.match(value):
            return "<uuid>"
    if key in ("ledgerVersion", "trackingNumber"):
        return "<varies>"
    return value


def cases():
    """(name, method, path, body, auth) where auth is a user, 'backend', a raw header or None."""
    rid = str(uuid.uuid4())
    yield "health", "GET", "/actuator/health", None, None
    yield "readiness", "GET", "/actuator/health/readiness", None, None
    yield "liveness", "GET", "/actuator/health/liveness", None, None
    yield "unknown health group", "GET", "/actuator/health/nope", None, None
    yield "info anonymous", "GET", "/actuator/info", None, None
    yield "info", "GET", "/actuator/info", None, "admin"
    yield "anonymous protected", "GET", "/api/v1/warehouse/locations", None, None
    yield "anonymous unknown path", "GET", "/api/v1/nothing", None, None
    yield "invalid token on public path", "GET", "/actuator/health", None, "Bearer abc.def.ghi"
    yield "client forbidden", "GET", "/api/v1/warehouse/locations", None, "client"
    yield "locations", "GET", "/api/v1/warehouse/locations", None, "warehouse"
    yield "unknown location", "PUT", "/api/v1/warehouse/locations/XYZ", {"active": True}, "warehouse"
    yield "location without active", "PUT", "/api/v1/warehouse/locations/KRK", {}, "warehouse"
    yield "location lower-case code", "PUT", "/api/v1/warehouse/locations/krk", {"active": True}, "warehouse"
    yield "queue", "GET", "/api/v1/warehouse/queue?page=-1&size=500", None, "warehouse"
    yield "queue bad page", "GET", "/api/v1/warehouse/queue?page=x", None, "warehouse"
    yield "shipments", "GET", "/api/v1/warehouse/shipments", None, "warehouse"
    yield "shipments bad status", "GET", "/api/v1/warehouse/shipments?status=NOPE", None, "warehouse"
    yield "shipment unknown", "GET", "/api/v1/warehouse/shipments/999999", None, "warehouse"
    yield "shipment bad id", "GET", "/api/v1/warehouse/shipments/abc", None, "warehouse"
    yield "release without order", "POST", "/api/v1/warehouse/shipments", {}, "warehouse"
    yield "release unknown order", "POST", "/api/v1/warehouse/shipments", {"orderId": 999999}, "warehouse"
    yield "release malformed json", "POST", "/api/v1/warehouse/shipments", "RAW:{oops", "warehouse"
    yield "release text body", "POST", "/api/v1/warehouse/shipments", "TEXT:hello", "warehouse"
    yield "release by client invalid body", "POST", "/api/v1/warehouse/shipments", {}, "client"
    yield "pick unknown", "POST", "/api/v1/warehouse/shipments/999999/pick", None, "warehouse"
    yield "pack bad weight", "POST", "/api/v1/warehouse/shipments/1/pack", {"weightKg": 31}, "warehouse"
    yield "pack weight decimals", "POST", "/api/v1/warehouse/shipments/1/pack", {"weightKg": 1.234}, "warehouse"
    yield "ship blank tracking", "POST", "/api/v1/warehouse/shipments/1/ship", {"carrier": "DHL", "trackingNumber": " "}, "warehouse"
    yield "ship bad format", "POST", "/api/v1/warehouse/shipments/999999/ship", {"carrier": "DHL", "trackingNumber": "12"}, "warehouse"
    yield "ship unknown carrier", "POST", "/api/v1/warehouse/shipments/1/ship", {"carrier": "FEDEX"}, "warehouse"
    yield "ship no carrier", "POST", "/api/v1/warehouse/shipments/1/ship", {}, "warehouse"
    yield "reallocate bad code", "POST", "/api/v1/warehouse/shipments/1/reallocate", {"targetLocation": "K-1"}, "warehouse"
    yield "reallocate unknown no body", "POST", "/api/v1/warehouse/shipments/999999/reallocate", None, "warehouse"
    yield "short pick invalid", "POST", "/api/v1/warehouse/shipments/1/short-pick", {"missingQuantity": 0}, "warehouse"
    yield "reconciliation", "GET", "/api/v1/warehouse/reconciliation", None, "warehouse"
    yield "public tracking unknown", "GET", "/api/v1/tracking/1234567890", None, None
    yield "public tracking post", "POST", "/api/v1/tracking/1234567890", None, None
    yield "order shipments unknown", "GET", "/api/v1/orders/999999/shipments", None, "client"
    yield "order shipment unknown", "GET", "/api/v1/orders/999999/shipment", None, "admin"
    yield "order tracking unknown", "GET", "/api/v1/orders/999999/shipment/tracking", None, "admin"
    yield "my returns", "GET", "/api/v1/returns?size=0", None, "client"
    yield "my return unknown", "GET", "/api/v1/returns/999999", None, "client"
    yield "return invalid", "POST", "/api/v1/orders/1/returns", {"items": []}, "client"
    yield "return item invalid", "POST", "/api/v1/orders/1/returns", {"reason": "DAMAGED", "items": [{"quantity": 0}]}, "client"
    yield "return bad reason", "POST", "/api/v1/orders/1/returns", {"reason": "BORED", "items": [{"productId": 1, "quantity": 1}]}, "client"
    yield "return unknown order", "POST", "/api/v1/orders/999999/returns", {"reason": "DAMAGED", "items": [{"productId": 1, "quantity": 1}]}, "client"
    yield "admin returns client", "GET", "/api/v1/admin/returns", None, "client"
    yield "admin returns", "GET", "/api/v1/admin/returns?status=REQUESTED", None, "admin"
    yield "admin returns bad status", "GET", "/api/v1/admin/returns?status=x", None, "admin"
    yield "admin return unknown", "POST", "/api/v1/admin/returns/999999/approve", None, "admin"
    yield "reject without note", "POST", "/api/v1/admin/returns/999999/reject", {"note": " "}, "admin"
    yield "suppliers", "GET", "/api/v1/admin/suppliers", None, "admin"
    yield "supplier invalid", "POST", "/api/v1/admin/suppliers", {"name": "", "email": "nope", "leadTimeDays": 400}, "admin"
    yield "supplier name taken", "POST", "/api/v1/admin/suppliers", {"name": "nordic electronics", "email": "a@b.test", "leadTimeDays": 1}, "admin"
    yield "supplier create", "POST", "/api/v1/admin/suppliers", {"name": f"Parity {rid[:8]}", "email": " p@q.test ", "leadTimeDays": 3}, "admin"
    yield "po list", "GET", "/api/v1/admin/purchase-orders", None, "admin"
    yield "po invalid", "POST", "/api/v1/admin/purchase-orders", {"lines": [{"productId": 1, "quantity": 0, "unitCost": 0.001}]}, "admin"
    yield "po duplicate product", "POST", "/api/v1/admin/purchase-orders", {"supplierId": 1, "lines": [{"productId": 1, "quantity": 1, "unitCost": 1}, {"productId": 1, "quantity": 2, "unitCost": 1}]}, "admin"
    yield "po unknown supplier", "POST", "/api/v1/admin/purchase-orders", {"supplierId": 999999}, "admin"
    yield "po unknown product", "POST", "/api/v1/admin/purchase-orders", {"supplierId": 1, "lines": [{"productId": 999999, "quantity": 1, "unitCost": 1}]}, "admin"
    yield "po create", "POST", "/api/v1/admin/purchase-orders", {"supplierId": 1, "note": "  Parity  ", "lines": [{"productId": 1, "quantity": 5, "unitCost": 640}, {"productId": 2, "quantity": 2, "unitCost": 1.5}]}, "admin"
    yield "po get", "GET", "/api/v1/admin/purchase-orders/1", None, "admin"
    yield "po submit", "POST", "/api/v1/admin/purchase-orders/1/submit", None, "admin"
    yield "po edit submitted", "PUT", "/api/v1/admin/purchase-orders/1", {"supplierId": 1}, "admin"
    yield "po receipt over", "POST", "/api/v1/admin/purchase-orders/1/receipts", {"requestId": rid, "lines": [{"productId": 1, "quantity": 9}]}, "admin"
    yield "po receipt", "POST", "/api/v1/admin/purchase-orders/1/receipts", {"requestId": rid, "lines": [{"productId": 1, "quantity": 2}]}, "admin"
    yield "po receipt replay", "POST", "/api/v1/admin/purchase-orders/1/receipts", {"requestId": rid, "lines": [{"productId": 1, "quantity": 2}]}, "admin"
    yield "po receipt replay differs", "POST", "/api/v1/admin/purchase-orders/1/receipts", {"requestId": rid, "lines": [{"productId": 1, "quantity": 3}]}, "admin"
    yield "po receipt not on order", "POST", "/api/v1/admin/purchase-orders/1/receipts", {"requestId": str(uuid.uuid4()), "lines": [{"productId": 7, "quantity": 1}]}, "admin"
    yield "po cancel partial", "POST", "/api/v1/admin/purchase-orders/1/cancel", None, "admin"
    yield "po draft create", "POST", "/api/v1/admin/purchase-orders", {"supplierId": 2}, "admin"
    yield "po submit empty", "POST", "/api/v1/admin/purchase-orders/2/submit", None, "admin"
    yield "po update draft", "PUT", "/api/v1/admin/purchase-orders/2", {"supplierId": 1, "lines": [{"productId": 3, "quantity": 1, "unitCost": "2.50"}]}, "admin"
    yield "po cancel draft", "POST", "/api/v1/admin/purchase-orders/2/cancel", None, "admin"
    yield "po list submitted", "GET", "/api/v1/admin/purchase-orders?status=PARTIALLY_RECEIVED", None, "admin"
    yield "reorder", "GET", "/api/v1/admin/inventory/reorder-suggestions?lowStockThreshold=1000", None, "admin"
    yield "reorder invalid", "GET", "/api/v1/admin/inventory/reorder-suggestions?lowStockThreshold=0", None, "admin"
    yield "stock anonymous", "GET", "/internal/v1/stock/items/1", None, None
    yield "stock user jwt", "GET", "/internal/v1/stock/items/1", None, "admin"
    yield "stock unknown path", "GET", "/internal/v1/stock/nothing", None, "backend"
    yield "stock item", "GET", "/internal/v1/stock/items/1", None, "backend"
    yield "stock item unknown", "GET", "/internal/v1/stock/items/999999", None, "backend"
    yield "stock movements", "GET", "/internal/v1/stock/movements?productId=1&size=3", None, "backend"
    yield "stock movements missing product", "GET", "/internal/v1/stock/movements", None, "backend"
    yield "reserve invalid", "POST", "/internal/v1/stock/reservations", {"username": " ", "lines": [{"productId": -1}, None]}, "backend"
    yield "reserve duplicate", "POST", "/internal/v1/stock/reservations", {"reservationId": rid, "username": "u", "lines": [{"productId": 1, "quantity": 1}, {"productId": 1, "quantity": 1}]}, "backend"
    yield "reserve unknown product", "POST", "/internal/v1/stock/reservations", {"reservationId": rid, "username": "u", "lines": [{"productId": 999999, "quantity": 1}]}, "backend"
    yield "reserve too many", "POST", "/internal/v1/stock/reservations", {"reservationId": rid, "username": "u", "lines": [{"productId": 2, "quantity": 99999}]}, "backend"
    yield "reserve", "POST", "/internal/v1/stock/reservations", {"reservationId": rid, "username": "u", "lines": [{"productId": 2, "quantity": 1}, {"productId": 1, "quantity": 1}]}, "backend"
    yield "reserve replay", "POST", "/internal/v1/stock/reservations", {"reservationId": rid, "username": "u", "lines": [{"productId": 1, "quantity": 1}, {"productId": 2, "quantity": 1}]}, "backend"
    yield "reserve other lines", "POST", "/internal/v1/stock/reservations", {"reservationId": rid, "username": "u", "lines": [{"productId": 1, "quantity": 2}]}, "backend"
    yield "confirm invalid", "POST", f"/internal/v1/stock/reservations/{rid}/confirm", {"orderId": 0}, "backend"
    yield "confirm bad uuid", "POST", "/internal/v1/stock/reservations/nope/confirm", {"orderId": 1}, "backend"
    yield "confirm", "POST", f"/internal/v1/stock/reservations/{rid}/confirm", {"orderId": 77}, "backend"
    yield "confirm other order", "POST", f"/internal/v1/stock/reservations/{rid}/confirm", {"orderId": 78}, "backend"
    yield "release confirmed", "POST", f"/internal/v1/stock/reservations/{rid}/release", None, "backend"
    yield "confirm unknown", "POST", f"/internal/v1/stock/reservations/{uuid.uuid4()}/confirm", {"orderId": 1}, "backend"
    yield "release unknown (tombstone)", "POST", f"/internal/v1/stock/reservations/{rid[:-4]}beef/release", None, "backend"
    yield "adjust zero", "POST", "/internal/v1/stock/adjustments", {"productId": 1, "delta": 0, "reason": "x", "requestId": rid, "actor": "a"}, "backend"
    yield "adjust invalid", "POST", "/internal/v1/stock/adjustments", {"productId": 0, "reason": ""}, "backend"
    yield "adjust", "POST", "/internal/v1/stock/adjustments", {"productId": 1, "delta": 3, "reason": "Recount", "requestId": rid, "actor": "admin"}, "backend"
    yield "adjust replay", "POST", "/internal/v1/stock/adjustments", {"productId": 1, "delta": 3, "reason": "Recount", "requestId": rid, "actor": "admin"}, "backend"
    yield "adjust replay differs", "POST", "/internal/v1/stock/adjustments", {"productId": 1, "delta": 4, "reason": "Recount", "requestId": rid, "actor": "admin"}, "backend"
    yield "adjust insufficient", "POST", "/internal/v1/stock/adjustments", {"productId": 1, "delta": -99999, "reason": "x", "requestId": str(uuid.uuid4()), "actor": "a"}, "backend"
    yield "adjust unknown", "POST", "/internal/v1/stock/adjustments", {"productId": 999999, "delta": 1, "reason": "x", "requestId": rid, "actor": "a"}, "backend"
    yield "item create invalid", "PUT", "/internal/v1/stock/items/900", {"initialQuantity": -1}, "backend"
    yield "item create", "PUT", "/internal/v1/stock/items/900", {"initialQuantity": 4, "actor": "admin"}, "backend"
    yield "item create existing", "PUT", "/internal/v1/stock/items/900", {"initialQuantity": 9, "actor": "admin"}, "backend"
    yield "item delete", "DELETE", "/internal/v1/stock/items/900", None, "backend"
    yield "item delete again", "DELETE", "/internal/v1/stock/items/900", None, "backend"
    yield "method not allowed", "DELETE", "/api/v1/warehouse/locations", None, "warehouse"
    yield "authenticated unknown path", "GET", "/api/v1/warehouse/nothing", None, "warehouse"
    yield "api docs", "GET", "/v3/api-docs", None, None


def run():
    tokens = {stack: {user: login(stack, user) for user in USERS} for stack in STACKS}
    differences = 0
    for name, method, path, body, auth in cases():
        results = {}
        for stack in STACKS:
            headers = {}
            if auth == "backend":
                headers["Authorization"] = f"Bearer {BACKEND_TOKEN}"
            elif auth in USERS:
                headers["Authorization"] = f"Bearer {tokens[stack][auth]}"
            elif auth:
                headers["Authorization"] = auth
            raw = None
            payload = body
            if isinstance(body, str) and body.startswith("RAW:"):
                raw, payload = body[4:].encode(), None
                headers["Content-Type"] = "application/json"
            elif isinstance(body, str) and body.startswith("TEXT:"):
                raw, payload = body[5:].encode(), None
                headers["Content-Type"] = "text/plain"
            status, content_type, data = call(method, STACKS[stack]["warehouse"] + path, payload, headers, raw)
            try:
                # Decimals are compared as written (640 vs 640.00), not as floats.
                parsed = normalise(json.loads(data, parse_float=lambda s: "#" + s)) if data else None
            except ValueError:
                parsed = data.decode(errors="replace")[:300]
            if path == "/v3/api-docs" and isinstance(parsed, dict):
                parsed.pop("servers", None)
            results[stack] = (status, (content_type or "").replace(" ", "").lower(), parsed)
        if results["java"] == results["rust"]:
            print(f"SAME {name}: {results['java'][0]}")
        else:
            differences += 1
            print(f"DIFF {name}")
            for stack, result in results.items():
                print(f"     {stack}: {json.dumps(result)[:700]}")
    print(f"\n{differences} difference(s)")
    return 1 if differences else 0


if __name__ == "__main__":
    sys.exit(run())
