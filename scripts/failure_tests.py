"""Failure-injection tests. Each asserts its outcome; evidence goes to evidence/failure_tests.md."""
import csv, json, os, shutil, sys, tempfile
from datetime import datetime, timedelta
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]
from metromart import generate, stream, transform, analytics, alerts
from metromart.lake import Lake
from policy_sim import decide, BUCKET

TMP = Path(tempfile.mkdtemp(prefix="metromart-"))
DATA = TMP / "data"
generate.generate(DATA, n_orders=3000)
OUT = ["# Failure-injection evidence", "Produced by `python scripts/failure_tests.py` (local simulation, 3,000-order dataset)."]

def note(title, *lines):
    OUT.extend(["", f"## {title}", *[f"- {l}" for l in lines]]); print("PASS", title)

def read_csv(name):
    with open(DATA / name) as f: return list(csv.DictReader(f))

def write_csv(name, rows):
    p = TMP / name; generate.write(p, rows); return p

def totals(lake):
    c = analytics.connect(lake)
    return (c.execute("SELECT COUNT(*), SUM(net_amount) FROM orders").fetchone()
            + c.execute("SELECT COUNT(*), SUM(payment_amount) FROM payments").fetchone())

def show(t):
    return f"orders={t[0]}, net_sales={t[1]}, payments={t[2]}, paid={t[3]}"

def new_lake(name):
    lake = Lake(TMP / name)
    lake.land(DATA / "orders_batch.csv", "orders"); lake.land(DATA / "payments_batch.csv", "payments")
    return lake

def fail(at, fn):
    os.environ["METROMART_FAIL_AT"] = at
    try:
        fn()
    except RuntimeError as e:
        return str(e)
    finally:
        del os.environ["METROMART_FAIL_AT"]
    raise AssertionError(f"{at} did not fire")

# 1 duplicate delivery
lake = new_lake("base"); transform.run(lake); base = totals(lake)
status = lake.land(DATA / "orders_batch.csv", "orders"); transform.run(lake)
reordered = write_csv("orders_redelivered.csv", read_csv("orders_batch.csv")[::-1])
status2 = lake.land(reordered, "orders"); r = transform.run(lake)["orders"]
assert status == "DUPLICATE_FILE" and status2 == "LANDED" and totals(lake) == base and r["inserted"] == 0
note("1. Duplicate delivery", f"Before: {show(base)}", f"Identical file again: ledger status {status}",
     f"Same rows in a different order (new checksum): accepted {r['accepted']}, inserted {r['inserted']}", f"After: {show(totals(lake))}")

# 2 late event
def event(eid, oid, when):
    iso = when.strftime("%Y-%m-%dT%H:%M:%SZ")
    return json.dumps({"event_id": eid, "event_type": "order_created", "event_time": iso, "ingestion_time": "2026-12-27T00:00:00Z",
        "payload": {"order_id": oid, "customer_id": "C00001", "product_id": "P0001", "channel": "web",
                    "order_timestamp": iso, "quantity": 1, "unit_price": 500, "discount": 0, "order_status": "placed"}})

def send(lake, line, **kw):
    (TMP / "one.json").write_text(line + "\n"); stream.publish(lake, TMP / "one.json"); return stream.consume(lake, **kw)

lake = new_lake("late"); transform.run(lake)
mark = datetime(2026, 12, 26, 12)
# same order_id routes to the same shard, so the watermark applies
send(lake, event("W1", "LATE1", mark))
transform.run(lake)
sig = lambda: {p.parent.name: p.name for p in (lake.root / "curated" / "orders").rglob("*.parquet")}
before, t0 = sig(), totals(lake)
a = send(lake, event("L1", "LATE1", mark - timedelta(days=3))); transform.run(lake)
after = sig()
b = send(lake, event("L2", "LATE1", mark - timedelta(days=40)))
c = send(lake, event("L2", "LATE1", mark - timedelta(days=40)), backfill=True); transform.run(lake)
assert a["late"] == 1 and a["accepted"] == 1 and b["rejected"] == 1 and c["accepted"] == 1
changed = sorted(k for k in after if before.get(k) != after[k])
assert changed == ["order_month=2026-12"] and totals(lake)[0] == t0[0]
note("2. Late event", f"3 days behind the watermark: {a}", f"Partitions rewritten: {changed}; untouched: {sorted(set(before) - set(changed))}",
     f"40 days behind: quarantined as beyond_lookback: {b}", f"Re-sent with backfill=True: {c}",
     "The late versions replaced the same order (the backfilled one moved it to November); order count unchanged.")

# 3 schema drift
lake = new_lake("drift"); transform.run(lake); t0 = totals(lake)
rows = read_csv("orders_batch.csv")[:100]
ren = lambda old, new: [{(new if k == old else k): v for k, v in r.items()} for r in rows]
lake.land(write_csv("alias.csv", ren("quantity", "qty")), "orders"); a = transform.run(lake)["orders"]
lake.land(write_csv("renamed.csv", ren("unit_price", "cost_each")), "orders"); b = transform.run(lake)["orders"]
lake.land(write_csv("typed.csv", [{**r, "quantity": "two"} for r in rows]), "orders"); c = transform.run(lake)["orders"]
notes = [r["note"] for r in lake.db.execute("SELECT note FROM files WHERE status='QUARANTINED'")]
assert a["bad_files"] == 0 and b["bad_files"] == 1 and c["bad_files"] == 1 and totals(lake) == t0
note("3. Schema drift", f"Known alias quantity -> qty adapted: {a}", f"Unknown rename and type change quarantined whole files:",
     *[f"`{n[:110]}`" for n in notes], "Curated totals unchanged.")

# 4 partial failure
lines = []
for i, at in enumerate(["after_raw", "before_publish", "mid_publish"]):
    lake = new_lake(f"crash{i}")
    err = fail(at, lambda: transform.run(lake))
    transform.run(lake)
    assert totals(lake) == base, (at, totals(lake), base)
    assert not list((lake.root / "staging").iterdir())
    lines.append(f"{at}: `{err}`; after restart {show(totals(lake))} (matches clean run)")
lake = new_lake("crash_stream"); stream.publish(lake, DATA / "stream_events.json")
err = fail("stream_before_checkpoint", lambda: stream.consume(lake)); stream.consume(lake); transform.run(lake)
clean = new_lake("clean_stream"); stream.publish(clean, DATA / "stream_events.json"); stream.consume(clean); transform.run(clean)
assert totals(lake) == totals(clean)
lines.append(f"stream_before_checkpoint: `{err}`; replayed from checkpoint, {show(totals(lake))} (matches clean run)")
note("4. Partial failure and restart", *lines)

# 5 permission denial
checks = [("AnalyticsRole", "s3:PutObject", f"{BUCKET}/raw/source=orders/x.csv", "explicitDeny"),
          ("AnalyticsRole", "s3:GetObject", f"{BUCKET}/raw/source=customers/x.csv", "explicitDeny"),
          ("AnalyticsRole", "s3:GetObject", f"{BUCKET}/curated/orders/x.parquet", "allowed"),
          ("TransformRole", "s3:DeleteObject", f"{BUCKET}/raw/source=orders/x.csv", "explicitDeny"),
          ("IngestionRole", "s3:GetObject", f"{BUCKET}/curated/orders/x.parquet", "implicitDeny")]
lines = []
for role, action, res, want in checks:
    got = decide(role, action, res); assert got == want, (role, action, got)
    lines.append(f"{role} {action} `{res.removeprefix(BUCKET)}` -> {got}")
note("5. Permission denial (offline policy simulation, not AWS)", *lines)

# 6 bad records
lake = Lake(TMP / "bad")
good = read_csv("orders_batch.csv")[:50]
bad = [{**good[0], "order_id": ""}, {**good[1], "order_timestamp": "31/02/2026 10:00:00"}, {**good[2], "quantity": "-2"},
       {**good[3], "unit_price": "-5"}, {**good[4], "order_status": "lost"}]
lake.land(write_csv("bad.csv", good + bad), "orders"); r = transform.run(lake)["orders"]
reasons = sorted(json.loads(l)["reject_reason"] for f in (lake.root / "quarantine").rglob("*.jsonl") for l in f.read_text().splitlines())
assert r["rejected"] == 5 and len(reasons) == 5 and r["accepted"] == 50
fired = alerts.evaluate(lake)
assert any(x.startswith("REJECT_RATE") for x in fired)
note("6. Bad records", f"Quality counts: {r}", f"Quarantine reasons: {reasons}", f"Alarms fired: {fired}")

# DR (extension G)
lake = Lake(TMP / "base"); t0 = totals(lake); transform.rebuild(lake)
assert totals(lake) == t0
note("Extra: rebuild curated from raw", f"Before delete: {show(t0)}", f"After rebuild: {show(totals(lake))}")

(ROOT / "evidence").mkdir(exist_ok=True)
(ROOT / "evidence" / "failure_tests.md").write_text("\n".join(OUT) + "\n")
shutil.rmtree(TMP)
