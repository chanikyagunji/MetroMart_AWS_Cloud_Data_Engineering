"""End-to-end run: generate, ingest batch and stream, transform, report."""
import json, shutil, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from metromart import generate, stream, transform, analytics
from metromart.lake import Lake

BATCH = {"customer_master": "customers", "orders_batch": "orders", "payments_batch": "payments",
         "inventory_events": "inventory", "delivery_events": "delivery"}

shutil.rmtree(ROOT / "lake", ignore_errors=True)
generate.generate(ROOT / "data")
lake = Lake(ROOT / "lake")
for name, source in BATCH.items():
    lake.land(ROOT / "data" / f"{name}.csv", source)
stream.publish(lake, ROOT / "data" / "stream_events.json")
s = stream.consume(lake)
result = {"stream": s, "batch_and_stream_transform": transform.run(lake)}
(ROOT / "evidence").mkdir(exist_ok=True)
(ROOT / "evidence" / "run_summary.json").write_text(json.dumps(result, indent=2))
analytics.report(lake, ROOT / "evidence" / "analytics_report.md")
print(json.dumps(result, indent=2))
