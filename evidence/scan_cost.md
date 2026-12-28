# Scan reduction (measured on local files; an estimate for Athena, not a billed figure)
Query: net sales by channel for order_month=2026-12.

| Layout | Bytes read |
|---|---|
| Raw batch CSV (full scan) | 1,681,855 |
| Curated Parquet, all partitions and columns | 944,002 |
| Curated Parquet, one month, two columns | 44,651 |

Reduction from CSV to pruned Parquet: 97.3%.
The CSV holds batch orders only; curated also holds streamed orders.
