import concurrent.futures
import hashlib
import hmac
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter

BASE_URL = os.getenv("BASE_URL", "http://localhost:8080").rstrip("/")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
NUM_RIDERS = int(os.getenv("RIDERS", "100"))
NUM_ORDERS = int(os.getenv("ORDERS", "200"))
NUM_RESTAURANTS = int(os.getenv("RESTAURANTS", "10"))
NUM_CUSTOMERS = int(os.getenv("CUSTOMERS", "20"))
RIDER_CAPACITY = int(os.getenv("CAPACITY", "2"))
MAX_WAIT_SECONDS = int(os.getenv("MAX_WAIT_SECONDS", "65"))

# Fresh area far from manual test coordinates
ORIGIN_LAT = 12.8000
ORIGIN_LNG = 77.4000


def http_json(method, path, body=None, headers=None, timeout=15):
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        if isinstance(body, (bytes, bytearray)):
            data = body
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            data = json.dumps(body, separators=(",", ":")).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(f"{BASE_URL}{path}", data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw}
    except Exception as e:
        return 0, {"error": str(e)}


def sign_webhook(raw_body):
    ts = str(int(time.time()))
    payload = f"{ts}.{raw_body}".encode("utf-8")
    sig = hmac.new(WEBHOOK_SECRET.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


def main():
    t0 = time.time()
    print(f"Target: {BASE_URL} | Riders: {NUM_RIDERS} (cap {RIDER_CAPACITY}) | Orders: {NUM_ORDERS}")

    status, actors = http_json("POST", "/api/eval/actors", {
        "riders": NUM_RIDERS,
        "restaurants": NUM_RESTAURANTS,
        "customers": NUM_CUSTOMERS,
        "near": {"lat": ORIGIN_LAT, "lng": ORIGIN_LNG},
        "rider_capacity": RIDER_CAPACITY,
    })
    if status != 200:
        print(f"FAIL: /api/eval/actors returned {status}: {actors}")
        sys.exit(1)

    riders = actors["riders"]
    restaurants = actors["restaurants"]
    customers = actors["customers"]
    rest_by_id = {r["id"]: r for r in restaurants}
    cust_by_id = {c["id"]: c for c in customers}

    # Spread riders across a ~2km grid so orders distribute naturally
    def ping_rider(idx):
        r = riders[idx]
        lat = ORIGIN_LAT + (idx // 10) * 0.002
        lng = ORIGIN_LNG + (idx % 10) * 0.002
        s, _ = http_json(
            "POST",
            f"/api/riders/{r['id']}/location",
            {"lat": round(lat, 6), "lng": round(lng, 6)},
            {"Authorization": f"Bearer {r['token']}"},
        )
        return s == 200

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        ok_pings = sum(ex.map(ping_rider, range(len(riders))))
    print(f"Initialized rider locations: {ok_pings}/{len(riders)}")

    # Create, pay, and mark orders READY concurrently
    orders = []
    lock = threading.Lock()
    failures = Counter()

    def create_pay_ready(i):
        cust = customers[i % len(customers)]
        rest = restaurants[i % len(restaurants)]
        lat = ORIGIN_LAT + random.uniform(0.0, 0.018)
        lng = ORIGIN_LNG + random.uniform(0.0, 0.018)
        s, order = http_json(
            "POST",
            "/api/orders",
            {
                "restaurantId": rest["id"],
                "total": 250,
                "deliveryLat": round(lat, 6),
                "deliveryLng": round(lng, 6),
            },
            {
                "Authorization": f"Bearer {cust['token']}",
                "Idempotency-Key": f"sim-{uuid.uuid4().hex}",
            },
        )
        if s != 200:
            with lock:
                failures[f"create_{s}"] += 1
            return None

        oid = order["id"]
        wh_raw = json.dumps({
            "id": f"sim_evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": 250},
        }, separators=(",", ":"))
        s, _ = http_json(
            "POST",
            "/api/payments/webhook",
            wh_raw,
            {"X-Signature": sign_webhook(wh_raw)},
        )
        if s != 200:
            with lock:
                failures[f"webhook_{s}"] += 1
            return None

        s, _ = http_json(
            "POST",
            f"/api/orders/{oid}/status",
            {"status": "READY"},
            {"Authorization": f"Bearer {rest['token']}"},
        )
        if s != 200:
            with lock:
                failures[f"ready_{s}"] += 1
            return None

        with lock:
            orders.append({"id": oid, "customer_id": cust["id"], "restaurant_id": rest["id"]})
        return oid

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        list(ex.map(create_pay_ready, range(NUM_ORDERS)))
    print(f"Orders created, paid & READY: {len(orders)}/{NUM_ORDERS} (failures: {dict(failures)})")

    # Poll offers and accept; run 1 concurrent duplicate-accept race test
    accepted_offers = set()
    race_result = None
    last_ping = time.time()
    deadline = time.time() + MAX_WAIT_SECONDS

    def process_rider(idx):
        nonlocal race_result
        r = riders[idx]
        s, data = http_json(
            "GET",
            f"/api/riders/{r['id']}/offers",
            headers={"Authorization": f"Bearer {r['token']}"},
        )
        if s != 200:
            return 0
        got = 0
        for off in data.get("offers", []):
            offer_id = off["offer_id"]
            with lock:
                if offer_id in accepted_offers:
                    continue
                do_race = race_result is None
                if do_race:
                    race_result = "running"

            if do_race:
                # Fire 5 simultaneous accept requests for the exact same offer
                def race_call(_):
                    rs, _ = http_json(
                        "POST",
                        f"/api/riders/{r['id']}/offers/{offer_id}/accept",
                        {},
                        {"Authorization": f"Bearer {r['token']}"},
                    )
                    return rs

                with concurrent.futures.ThreadPoolExecutor(max_workers=5) as rx:
                    codes = list(rx.map(race_call, range(5)))
                wins = sum(1 for c in codes if c == 200)
                with lock:
                    race_result = (wins, codes)
                    if wins > 0:
                        accepted_offers.add(offer_id)
                got += wins
            else:
                acc_s, _ = http_json(
                    "POST",
                    f"/api/riders/{r['id']}/offers/{offer_id}/accept",
                    {},
                    {"Authorization": f"Bearer {r['token']}"},
                )
                if acc_s == 200:
                    with lock:
                        accepted_offers.add(offer_id)
                    got += 1
        return got

    total_accepted = 0
    round_no = 0
    while time.time() < deadline and total_accepted < len(orders):
        round_no += 1
        if time.time() - last_ping > 25:
            with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
                list(ex.map(ping_rider, range(len(riders))))
            last_ping = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
            round_wins = sum(ex.map(process_rider, range(len(riders))))
        total_accepted += round_wins
        print(f"Round {round_no}: +{round_wins} accepted (total {total_accepted}/{len(orders)})")
        if round_wins == 0:
            time.sleep(3)

    # Audit every order from the API
    rider_assignments = Counter()
    order_riders = {}
    double_assigned = 0

    def fetch_order(o):
        cust = cust_by_id[o["customer_id"]]
        s, data = http_json(
            "GET",
            f"/api/orders/{o['id']}",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
        if s == 200:
            return o["id"], data.get("rider_id")
        return o["id"], None

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        for oid, rid in ex.map(fetch_order, orders):
            if rid:
                if oid in order_riders and order_riders[oid] != rid:
                    double_assigned += 1
                order_riders[oid] = rid
                rider_assignments[rid] += 1

    over_capacity = {rid: cnt for rid, cnt in rider_assignments.items() if cnt > RIDER_CAPACITY}
    elapsed = round(time.time() - t0, 1)

    print("\n=== SIMULATION SUMMARY ===")
    print(f"Elapsed               : {elapsed}s")
    print(f"Orders READY          : {len(orders)}/{NUM_ORDERS}")
    print(f"Orders assigned       : {len(order_riders)}/{len(orders)}")
    print(f"Riders used           : {len(rider_assignments)}/{NUM_RIDERS}")
    print(f"Max load per rider    : {max(rider_assignments.values(), default=0)} (cap {RIDER_CAPACITY})")
    print(f"Double assignments    : {double_assigned}")
    print(f"Over-capacity riders  : {len(over_capacity)}")
    if isinstance(race_result, tuple):
        print(f"5x concurrent accept  : {race_result[0]} succeeded, codes={race_result[1]}")
    else:
        print(f"5x concurrent accept  : {race_result}")

    ok = (
        double_assigned == 0
        and len(over_capacity) == 0
        and isinstance(race_result, tuple)
        and race_result[0] == 1
    )
    if ok:
        print("RESULT: PASS (zero double assignments, zero capacity violations, race-safe accept)")
        sys.exit(0)
    else:
        print("RESULT: FAIL (check invariants above)")
        sys.exit(1)


if __name__ == "__main__":
    main()