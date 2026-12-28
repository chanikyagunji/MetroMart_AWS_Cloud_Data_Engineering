"""Deterministic synthetic data with deliberate defects. No real customer data."""
import csv, json, random, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

IST = timezone(timedelta(hours=5, minutes=30))
START = datetime(2026, 10, 1, tzinfo=timezone.utc)
END = datetime(2026, 12, 27, tzinfo=timezone.utc)

def ts(rng, t):
    """Three timestamp styles used by different source systems."""
    return rng.choice([
        t.strftime("%Y-%m-%dT%H:%M:%SZ"),
        t.astimezone(IST).isoformat(),
        t.astimezone(IST).strftime("%d/%m/%Y %H:%M:%S"),  # no offset: assumed IST
    ])

def write(path, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader(); w.writerows(rows)

def generate(out, n_orders=22000, seed=7):
    rng = random.Random(seed); out = Path(out); out.mkdir(parents=True, exist_ok=True)
    span = int((END - START).total_seconds())
    when = lambda: START + timedelta(seconds=rng.randrange(span))
    customers = [{"customer_id": f"C{i:05d}", "city": rng.choice(["Hyderabad", "Chennai", "Bengaluru", "Pune", "Mumbai"]),
                  "customer_segment": rng.choice(["regular", "premium", "new"]),
                  "email": f"user{i}@example.com"} for i in range(1, 2001)]
    orders, payments, delivery = [], [], []
    for i in range(1, n_orders + 1):
        t, qty, price = when(), rng.randint(1, 5), round(rng.uniform(20, 2000), 2)
        disc = round(qty * price * rng.choice([0, 0, 0.05, 0.1]), 2)
        status = rng.choice(["placed", "Confirmed", "SHIPPED", "delivered", "delivered", "cancelled", "canceled"])
        o = {"order_id": f"O{i:07d}", "customer_id": rng.choice(customers)["customer_id"],
             "product_id": f"P{rng.randint(1, 200):04d}",
             "channel": rng.choice(["web", "Website", "APP", "mobile_app", "store", "POS", "partner"]),
             "order_timestamp": ts(rng, t), "quantity": qty, "unit_price": price, "discount": disc, "order_status": status}
        orders.append(o)
        if rng.random() < 0.93 and not status.lower().startswith("cancel"):
            amount = round(qty * price - disc, 2)
            if rng.random() < 0.02: amount = round(amount + rng.uniform(1, 50), 2)  # mismatch
            payments.append({"payment_id": f"PAY{i:07d}", "order_id": o["order_id"],
                             "payment_timestamp": ts(rng, t + timedelta(minutes=2)), "payment_amount": amount,
                             "payment_status": rng.choice(["success", "captured", "PAID", "success", "failed"]) if rng.random() < 0.1 else "success",
                             "payment_method": rng.choice(["UPI", "card", "credit_card", "COD", "netbanking"])})
        if status.lower() in ("shipped", "delivered") and rng.random() < 0.5:
            delivery.append({"event_id": f"DEL{i:07d}", "order_id": o["order_id"], "event_timestamp": ts(rng, t + timedelta(hours=rng.randint(1, 48))),
                             "delivery_status": "delivered" if status.lower() == "delivered" else rng.choice(["dispatched", "In Transit"]),
                             "location_id": f"L{rng.randint(1, 20):02d}"})
    for i in range(40):  # payments with no order
        payments.append({"payment_id": f"PAYX{i:05d}", "order_id": f"O9{i:06d}", "payment_timestamp": ts(rng, when()),
                         "payment_amount": 100.0, "payment_status": "success", "payment_method": "UPI"})
    # defects: missing key, bad date, negative quantity, bad channel, exact duplicates
    orders += [{**orders[i], "order_id": ""} for i in range(20)]
    orders += [{**orders[i], "order_id": f"BADD{i}", "order_timestamp": "31/02/2026 10:00:00"} for i in range(20)]
    orders += [{**orders[i], "order_id": f"BADQ{i}", "quantity": -2} for i in range(20)]
    orders += [{**orders[i], "order_id": f"BADC{i}", "channel": "fax"} for i in range(10)]
    orders += orders[100:300]
    inventory = [{"event_id": f"INV{i:06d}", "product_id": f"P{rng.randint(1, 200):04d}", "event_timestamp": ts(rng, when()),
                  "location_id": f"L{rng.randint(1, 20):02d}", "stock_change": rng.randint(-10, 25) or 1,
                  "event_type": rng.choice(["restock", "sale", "return", "adjustment"])} for i in range(1, 5001)]
    for name, rows in [("customer_master", customers), ("orders_batch", orders), ("payments_batch", payments),
                       ("inventory_events", inventory), ("delivery_events", delivery)]:
        write(out / f"{name}.csv", rows)

    # stream: order/payment events in roughly event-time order over the last 2 days
    lines, t = [], END - timedelta(days=2)
    iso = lambda d: d.strftime("%Y-%m-%dT%H:%M:%SZ")
    for i in range(1, 5201):
        t += timedelta(seconds=30)
        et = t - timedelta(hours=3) if i % 400 == 0 else t          # late but inside lookback
        if i % 1700 == 0: et = t - timedelta(days=20)               # beyond 7-day lookback
        oid = f"S{(i + 1) // 2:07d}"
        if i % 2:
            kind, payload = "order_created", {"order_id": oid, "customer_id": rng.choice(customers)["customer_id"], "product_id": f"P{rng.randint(1, 200):04d}",
                "channel": "mobile_app", "order_timestamp": iso(et), "quantity": 1, "unit_price": 100.0, "discount": 0, "order_status": "placed"}
        else:
            kind, payload = "payment_captured", {"payment_id": "PAY" + oid, "order_id": oid, "payment_timestamp": iso(et),
                "payment_amount": 100.0, "payment_status": "captured", "payment_method": "upi"}
        e = {"event_id": f"EVT{i:07d}", "event_type": kind, "event_time": iso(et), "ingestion_time": iso(t + timedelta(seconds=2)), "payload": payload}
        lines.append(json.dumps(e))
        if i % 100 == 0: lines.append(json.dumps(e))                # redelivery
        if i % 1000 == 0:
            lines += ['{"event_id": "BROKEN', json.dumps({**e, "event_id": ""}),
                      json.dumps({**e, "event_id": f"BT{i}", "event_time": "yesterday"}),
                      json.dumps({**e, "event_id": f"UT{i}", "event_type": "mystery"})]
    (out / "stream_events.json").write_text("\n".join(lines) + "\n")

if __name__ == "__main__":
    generate(sys.argv[1] if len(sys.argv) > 1 else "data")
