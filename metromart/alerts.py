"""Local stand-in for the CloudWatch alarms in infra/template.yaml."""
from datetime import datetime, timedelta

def evaluate(lake, as_of=None, max_reject_pct=5.0, max_age_hours=26):
    q = lake.db.execute
    alarms = []
    last = q("SELECT source, status FROM runs r WHERE rowid=(SELECT MAX(rowid) FROM runs WHERE source=r.source)").fetchall()
    alarms += [f"FAILED_RUN {r['source']}" for r in last if r["status"] == "FAILED"]
    for r in q("""SELECT source, input_count, rejected_count FROM runs r WHERE rowid=
                  (SELECT MAX(rowid) FROM runs WHERE source=r.source AND input_count IS NOT NULL)"""):
        pct = 100 * r["rejected_count"] / max(r["input_count"], 1)
        if pct > max_reject_pct:
            alarms.append(f"REJECT_RATE {r['source']} {pct:.1f}%")
    now = as_of or datetime.utcnow()
    for r in q("SELECT source, MAX(arrival_ts) t FROM files WHERE status='PROCESSED' GROUP BY source"):
        if now - datetime.fromisoformat(r["t"]) > timedelta(hours=max_age_hours):
            alarms.append(f"FRESHNESS {r['source']}")
    return alarms
