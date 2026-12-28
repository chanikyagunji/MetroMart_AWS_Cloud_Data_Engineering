# Design notes

## Zones and layout
- `raw/source=<s>/ingest_date=YYYY-MM-DD/<id>_<file>`: every arrival kept under a new key.
- `curated/<table>/<partition>=YYYY-MM/`: Parquet (Snappy).
- `quarantine/`: rejected rows with a reason, and whole files that fail the contract.

## Partitioning
Orders, payments, inventory and delivery are partitioned by **month** of event time (UTC storage).
At about 22,000 orders over three months, daily partitions would hold a few hundred rows each.
The cost is that a late record rewrites a whole month. Move to daily partitions when a day's data
reaches roughly 128 MB. Customers is small and unpartitioned.
Each rewrite produces one file per partition, so small files do not pile up.

## Assumptions
- Timestamps without an offset are IST. Curated timestamps are instants; queries group by UTC date.
- `discount` is an absolute amount per order line. `gross = quantity x unit_price`, `net = gross - discount`.
- Net sales exclude cancelled orders. Paid means payment status `success`.

## Duplicates and winners
1. File: a SHA-256 already in the ledger for that source is kept in raw and marked `DUPLICATE_FILE`.
2. Stream: `event_id` is recorded with the shard checkpoint in one transaction.
3. Record: one row per business key. Orders, payments, customers: the latest arrival wins.
   Inventory and delivery events are immutable: the first arrival wins.

Limitation: "latest arrival" means an old version redelivered later with a different checksum would
overwrite a newer one. A source `updated_at` column would fix this.

## Late data
Watermark is per shard. More than 15 minutes behind it counts as late. Up to 7 days is merged into
the affected month. Older is quarantined as `beyond_lookback` until re-sent with `backfill=True`.
This applies to the stream; batch files are accepted at any age.

## Recovery
- Spark writes to `staging/<run_id>/`. A `_commit.json` marker is written when all output is complete.
- Restart finishes a committed publish and discards an uncommitted one. Files are marked processed last,
  and the merge is idempotent, so reprocessing does not double-count.
- Publishing several partitions is not atomic for a reader that queries in the middle of it.
  Apache Iceberg would provide that on AWS.
- The AWS Glue job overwrites partitions in place and does not have this commit step.
- Disaster recovery: `transform.rebuild` recreates curated from raw. Proposed targets (not measured on AWS):
  RPO = last raw object landed, RTO = 1 hour. S3 versioning covers accidental overwrite or delete.

## Schema contracts
`contracts/*.json` (versioned) hold required fields, types, accepted values and column aliases.
A new alias is backward compatible. Missing required fields, or over 50% rejected rows, quarantines the file.
Extra columns are ignored.

## Security
- `email` is dropped before curated and quarantined rows. It remains in raw.
- Analytics role: read curated only, explicit deny on raw and quarantine.
- Customer-managed KMS key, owned by the platform team, rotated yearly. Old key material stays
  usable for decryption, so existing objects need no re-encryption.
- Athena access is controlled by workgroup, Glue Catalog IAM actions and S3 read permission together.

| Risk | Control |
|---|---|
| Public bucket | Block Public Access, ACLs disabled, TLS-only policy |
| Excessive IAM permission | One role per duty, resource-scoped; review with IAM Access Analyzer |
| Sensitive data published | Email dropped in code; analytics cannot read raw |

To check the deny on AWS after deployment:

    aws iam simulate-principal-policy --policy-source-arn <analytics-role-arn> \
      --action-names s3:PutObject --resource-arns arn:aws:s3:::<bucket>/raw/test.csv

## Cost
The main charges would be Kinesis shard hours, Glue DPU time, KMS requests, S3 storage and Athena scans.
Delete the stack after the demo (the data bucket is retained and must be emptied separately).

## Scale test plan
Run `generate.generate(path, n_orders=200000)` and then 2,000,000; record run time and memory per stage.
The stream consumer reads each shard log into memory and quarantined rows are collected to the driver,
so those are the first two things to change at larger volumes.
