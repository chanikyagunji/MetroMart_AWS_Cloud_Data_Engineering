"""Extension C: bytes a monthly net-sales query must read, CSV vs Parquet with pruning and column projection."""
import sys
from pathlib import Path
import pyarrow.parquet as pq
ROOT = Path(__file__).resolve().parent.parent
csv_bytes = (ROOT / "data" / "orders_batch.csv").stat().st_size
files = sorted((ROOT / "lake" / "curated" / "orders").rglob("*.parquet"))
month = sorted({f.parent.name for f in files})[-1]
cols = {"channel", "net_amount"}
def column_bytes(f):
    md = pq.ParquetFile(f).metadata
    return sum(md.row_group(g).column(c).total_compressed_size for g in range(md.num_row_groups)
               for c in range(md.num_columns) if md.row_group(g).column(c).path_in_schema in cols)
total = sum(f.stat().st_size for f in files)
pruned = sum(column_bytes(f) for f in files if f.parent.name == month)
text = f"""# Scan reduction (measured on local files; an estimate for Athena, not a billed figure)
Query: net sales by channel for {month}.

| Layout | Bytes read |
|---|---|
| Raw batch CSV (full scan) | {csv_bytes:,} |
| Curated Parquet, all partitions and columns | {total:,} |
| Curated Parquet, one month, two columns | {pruned:,} |

Reduction from CSV to pruned Parquet: {100 * (1 - pruned / csv_bytes):.1f}%.
The CSV holds batch orders only; curated also holds streamed orders.
"""
(ROOT / "evidence" / "scan_cost.md").write_text(text); print(text)
