# MetroMart: serverless data lake prototype (Day 07 hackathon)

A **local simulation** of the AWS design, plus the matching AWS configuration.
Nothing here has been deployed to an AWS account.

## Run it
Needs Python 3.10+ and Java 17+ (tested on Python 3.13, Java 21, PySpark 4.3, Linux).

    pip install -r requirements.txt
    python scripts/run_demo.py        # generate, ingest, transform, report (rebuilds lake/)
    python scripts/failure_tests.py   # six failure tests plus a rebuild test
    python scripts/scan_cost.py       # scan reduction, after run_demo

Evidence is written to `evidence/`.

## Flow

    CSV files ------------------------> raw/ -> PySpark validate + merge -> curated/ (Parquet) -> Athena
    stream_events.json -> Kinesis sim -> raw/            |
                                                     quarantine/

| AWS service | Local stand-in | AWS configuration |
|---|---|---|
| S3 | `lake/` folders | bucket, KMS, lifecycle, public access block |
| Kinesis | `metromart/stream.py` (4 shards, checkpoints) | 1-shard stream |
| Glue / PySpark | `metromart/transform.py`, `rules.py` | `glue/glue_job.py` |
| Glue Catalog / Athena | Parquet + DuckDB | tables with partition projection, workgroup |
| Step Functions | `transform.run` | state machine with retry and failure notice |
| CloudWatch | `metromart/alerts.py` | three alarms |
| IAM | `scripts/policy_sim.py` | ingestion, transform, analytics roles |

All AWS resources are in `infra/template.yaml`. More detail: [docs/design.md](docs/design.md).

## Not done yet
- Deploy the stack and run the Glue job and Athena queries on AWS.
- AWS stream consumer: the template creates the Kinesis stream, but nothing writes it to S3 or validates it.
- AWS ingestion ledger: the local ledger is SQLite. The Glue job takes one object key per run and has no file-checksum ledger.
- S3 event trigger for the state machine (start it with `{"source": "orders", "key": "raw/..."}`).
- `ops_runs` / `ops_files` are not registered in Glue, so query 06 runs locally only.

## Suggested ownership
| Student | Read first |
|---|---|
| 1: lake, IAM, security | `infra/template.yaml`, `scripts/policy_sim.py` |
| 2: ingestion, events, ledger | `metromart/lake.py`, `stream.py` |
| 3: transforms, quality | `metromart/rules.py`, `transform.py`, `contracts/` |
| 4: catalog, SQL, monitoring | `sql/`, `analytics.py`, `alerts.py` |
| 5: orchestration, testing | `scripts/failure_tests.py`, `glue/glue_job.py` |
