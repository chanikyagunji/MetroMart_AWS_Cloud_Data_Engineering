"""Kinesis stand-in: sharded append-only logs, per-shard checkpoints, idempotent consumer."""
import csv, json, tempfile, zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from .lake import fail_point

SHARDS = 4
TYPES = {"order_created": ("orders", "order_id"), "payment_captured": ("payments", "payment_id")}
ALLOWED_LATENESS = timedelta(minutes=15)   # older than watermark minus this = late
LOOKBACK = timedelta(days=7)               # older than this needs an explicit backfill

def parse_time(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)

def publish(lake, events_file):
    logs = [open(lake.root / "stream" / f"shard-{i}.log", "a") for i in range(SHARDS)]
    for line in Path(events_file).read_text().splitlines():
        try:
            key = json.loads(line)["payload"]["order_id"]
        except Exception:
            key = line
        logs[zlib.crc32(key.encode()) % SHARDS].write(line + "\n")
    for f in logs: f.close()

def check(line):
    """Return (event, None) or (None, reason)."""
    try:
        e = json.loads(line)
    except json.JSONDecodeError:
        return None, "malformed_json"
    if not e.get("event_id"): return None, "missing_event_id"
    if e.get("event_type") not in TYPES: return None, "unknown_event_type"
    try:
        e["_time"] = parse_time(e["event_time"]); parse_time(e["ingestion_time"])
    except (KeyError, ValueError):
        return None, "invalid_timestamp"
    if not (e.get("payload") or {}).get(TYPES[e["event_type"]][1]): return None, "missing_business_key"
    return e, None

def consume(lake, batch=500, backfill=False):
    stats = dict(read=0, accepted=0, duplicate=0, rejected=0, late=0)
    db = lake.db
    for shard in range(SHARDS):
        log = lake.root / "stream" / f"shard-{shard}.log"
        lines = log.read_text().splitlines() if log.exists() else []
        row = db.execute("SELECT sequence FROM checkpoints WHERE shard=?", (shard,)).fetchone()
        start = row[0] if row else 0
        # watermark is per shard, so shards can be consumed in any order
        row = db.execute("SELECT value FROM state WHERE key=?", (f"watermark-{shard}",)).fetchone()
        mark = parse_time(row[0]) if row else None
        for offset in range(start, len(lines), batch):
            chunk = lines[offset:offset + batch]
            good, bad, ids = {}, [], set()
            for seq, line in enumerate(chunk, offset):
                stats["read"] += 1
                e, reason = check(line)
                if e and (e["event_id"] in ids or db.execute("SELECT 1 FROM seen_events WHERE event_id=?", (e["event_id"],)).fetchone()):
                    stats["duplicate"] += 1; continue
                if e and mark and e["_time"] < mark - ALLOWED_LATENESS:
                    stats["late"] += 1
                    if e["_time"] < mark - LOOKBACK and not backfill:
                        reason = "beyond_lookback"
                if reason:
                    bad.append({"reason": reason, "shard": shard, "sequence": seq, "record": line})
                    stats["rejected"] += 1; continue
                ids.add(e["event_id"]); stats["accepted"] += 1
                mark = max(mark or e["_time"], e["_time"])
                good.setdefault(TYPES[e["event_type"]][0], []).append(e["payload"])
            with tempfile.TemporaryDirectory() as tmp:
                name = f"shard{shard}-seq{offset}"
                raw = Path(tmp) / f"{name}.jsonl"; raw.write_text("\n".join(chunk) + "\n")
                lake.land(raw, "stream")                         # original bytes, kept as received
                for source, rows in good.items():
                    p = Path(tmp) / f"{name}-{source}.csv"
                    with open(p, "w", newline="") as f:
                        w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
                    lake.land(p, source)
            fail_point("stream_before_checkpoint")
            lake.quarantine(f"source=stream/shard-{shard}.jsonl", bad)
            with db:  # checkpoint, event ids and watermark commit together
                db.executemany("INSERT OR IGNORE INTO seen_events VALUES(?)", [(i,) for i in ids])
                db.execute("INSERT OR REPLACE INTO checkpoints VALUES(?,?)", (shard, offset + len(chunk)))
                if mark:
                    db.execute("INSERT OR REPLACE INTO state VALUES(?,?)", (f"watermark-{shard}", mark.strftime("%Y-%m-%dT%H:%M:%SZ")))
    return stats
