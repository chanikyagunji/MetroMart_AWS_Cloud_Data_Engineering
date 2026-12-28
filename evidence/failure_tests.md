# Failure-injection evidence
Produced by `python scripts/failure_tests.py` (local simulation, 3,000-order dataset).

## 1. Duplicate delivery
- Before: orders=3000, net_sales=8605996.34, payments=2030, paid=5693310.63
- Identical file again: ledger status DUPLICATE_FILE
- Same rows in a different order (new checksum): accepted 3200, inserted 0
- After: orders=3000, net_sales=8605996.34, payments=2030, paid=5693310.63

## 2. Late event
- 3 days behind the watermark: {'read': 1, 'accepted': 1, 'duplicate': 0, 'rejected': 0, 'late': 1}
- Partitions rewritten: ['order_month=2026-12']; untouched: ['order_month=2026-10', 'order_month=2026-11']
- 40 days behind: quarantined as beyond_lookback: {'read': 1, 'accepted': 0, 'duplicate': 0, 'rejected': 1, 'late': 1}
- Re-sent with backfill=True: {'read': 1, 'accepted': 1, 'duplicate': 0, 'rejected': 0, 'late': 1}
- The late versions replaced the same order (the backfilled one moved it to November); order count unchanged.

## 3. Schema drift
- Known alias quantity -> qty adapted: {'input': 100, 'accepted': 100, 'rejected': 0, 'duplicate': 100, 'inserted': 0, 'bad_files': 0}
- Unknown rename and type change quarantined whole files:
- `schema_drift: missing ['unit_price']; got ['order_id', 'customer_id', 'product_id', 'channel', 'order_timestam`
- `reject_rate 100/100`
- Curated totals unchanged.

## 4. Partial failure and restart
- after_raw: `injected failure at after_raw`; after restart orders=3000, net_sales=8605996.34, payments=2030, paid=5693310.63 (matches clean run)
- before_publish: `injected failure at before_publish`; after restart orders=3000, net_sales=8605996.34, payments=2030, paid=5693310.63 (matches clean run)
- mid_publish: `injected failure at mid_publish`; after restart orders=3000, net_sales=8605996.34, payments=2030, paid=5693310.63 (matches clean run)
- stream_before_checkpoint: `injected failure at stream_before_checkpoint`; replayed from checkpoint, orders=5600, net_sales=8865996.34, payments=4627, paid=5953010.63 (matches clean run)

## 5. Permission denial (offline policy simulation, not AWS)
- AnalyticsRole s3:PutObject `/raw/source=orders/x.csv` -> explicitDeny
- AnalyticsRole s3:GetObject `/raw/source=customers/x.csv` -> explicitDeny
- AnalyticsRole s3:GetObject `/curated/orders/x.parquet` -> allowed
- TransformRole s3:DeleteObject `/raw/source=orders/x.csv` -> explicitDeny
- IngestionRole s3:GetObject `/curated/orders/x.parquet` -> implicitDeny

## 6. Bad records
- Quality counts: {'input': 55, 'accepted': 50, 'rejected': 5, 'duplicate': 0, 'inserted': 50, 'bad_files': 0}
- Quarantine reasons: ['invalid_order_status', 'invalid_order_timestamp', 'missing_order_id', 'negative_unit_price', 'non_positive_quantity']
- Alarms fired: ['REJECT_RATE orders 9.1%']

## Extra: rebuild curated from raw
- Before delete: orders=3000, net_sales=8605996.34, payments=2030, paid=5693310.63
- After rebuild: orders=3000, net_sales=8605996.34, payments=2030, paid=5693310.63
