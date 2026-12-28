"""Incremental raw -> curated. Only unprocessed files are read; only touched partitions are rewritten."""
import json, shutil, uuid
from pathlib import Path
import pyarrow as pa, pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F
from .lake import fail_point, now
from .rules import load_contract, map_columns, validate, shape, merge

SOURCES = ["customers", "orders", "payments", "inventory", "delivery"]
MAX_REJECT_RATE = 0.5
_spark = None

def spark():
    global _spark
    if _spark is None:
        _spark = (SparkSession.builder.master("local[2]").appName("metromart")
                  .config("spark.sql.session.timeZone", "Asia/Kolkata")  # offset-less source times are IST
                  .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
                  .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
                  .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS").getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark

def recover(lake):
    """Finish a publish that was committed but interrupted; discard uncommitted staging."""
    for stage in (lake.root / "staging").iterdir():
        commit = stage / "_commit.json"
        if commit.exists():
            for rel in json.loads(commit.read_text()):
                src, dst = stage / rel, lake.root / "curated" / rel
                if src.exists():
                    shutil.rmtree(dst, ignore_errors=True)
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    src.rename(dst)
                    fail_point("mid_publish")
        shutil.rmtree(stage)

def read_new(lake, files, contract):
    """Read each file; a file missing required columns is quarantined whole."""
    frames, bad = [], []
    for f in files:
        path = str(lake.root / f["object_key"])
        df = spark().read.option("header", True).option("escape", '"').csv(path)
        mapping, missing = map_columns(df.columns, contract)
        if missing:
            bad.append((f, f"schema_drift: missing {missing}; got {df.columns}"))
            continue
        df = df.select(*[F.col(f"`{raw}`").alias(c) for raw, c in mapping.items()]) \
               .withColumn("_file_id", F.lit(f["file_id"])).withColumn("_row", F.monotonically_increasing_id())
        frames.append((f, df))
    return frames, bad

def quarantine_file(lake, f, note):
    dst = lake.root / "quarantine" / f["object_key"].removeprefix("raw/")
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(lake.root / f["object_key"], dst)
    lake.db.execute("UPDATE files SET status='QUARANTINED', note=?, processed_ts=? WHERE file_id=?", (note, now(), f["file_id"]))

def process(lake, source, run_id):
    contract = load_contract(source)
    files = lake.db.execute("SELECT * FROM files WHERE source=? AND status='LANDED' ORDER BY file_id", (source,)).fetchall()
    if not files:
        return None
    frames, bad_files = read_new(lake, files, contract)
    accepted_frames, rejected, counts, row_counts = [], [], dict(input=0, accepted=0, rejected=0), {}
    for f, df in frames:
        checked = validate(df, contract).cache()
        total = checked.count()
        bad = checked.where("reject_reason is not null")
        n_bad = bad.count()
        counts["input"] += total; counts["rejected"] += n_bad
        row_counts[f["file_id"]] = total
        secret = [n for n, k in contract["fields"].items() if k == "sensitive"]
        keep = [c for c in contract["fields"] if c not in secret] + ["reject_reason", "_file_id"]
        rejected += [r.asDict() for r in bad.select(*keep).collect()]
        if total and n_bad / total > MAX_REJECT_RATE:
            bad_files.append((f, f"reject_rate {n_bad}/{total}"))
            continue
        counts["accepted"] += total - n_bad
        accepted_frames.append(shape(checked.where("reject_reason is null"), contract))

    stage = lake.root / "staging" / run_id
    inserted = 0
    if accepted_frames:
        new = accepted_frames[0]
        for d in accepted_frames[1:]:
            new = new.unionByName(d)
        key, part = contract["key"], contract["partition_column"]
        table = lake.root / "curated" / source
        old_count, combined = 0, new
        if table.exists():
            old = spark().read.parquet(str(table))
            if part:  # partitions of incoming rows, plus partitions already holding the same keys
                parts = {r[0] for r in new.select(part).distinct().collect()}
                parts |= {r[0] for r in old.join(new.select(key), key, "left_semi").select(part).distinct().collect()}
                old = old.where(F.col(part).isin(sorted(parts)))
            old_count = old.count()
            combined = old.unionByName(new)
        result = merge(combined, contract).cache()
        inserted = result.count() - old_count
        writer = result.repartition(part) if part else result.coalesce(1)
        writer = writer.write.mode("overwrite")
        (writer.partitionBy(part) if part else writer).parquet(str(stage / source))
        rels = [f"{source}/{p.name}" for p in (stage / source).iterdir() if p.is_dir()] if part else [source]
        fail_point("before_publish")
        (stage / "_commit.json").write_text(json.dumps(rels))  # commit point
        recover(lake)

    lake.quarantine(f"source={source}/run_id={run_id}.jsonl", rejected)
    with lake.db:
        for f, note in bad_files:
            quarantine_file(lake, f, note)
        lake.db.executemany("UPDATE files SET status='PROCESSED', row_count=?, processed_ts=? WHERE file_id=? AND status='LANDED'",
                            [(row_counts.get(f["file_id"]), now(), f["file_id"]) for f, _ in frames])
    counts.update(duplicate=counts["accepted"] - inserted, inserted=inserted, bad_files=len(bad_files))
    return counts

def export_ops(lake):
    for name in ("runs", "files"):
        rows = [dict(r) for r in lake.db.execute(f"SELECT * FROM {name}")]
        if rows:
            out = lake.root / "curated" / f"ops_{name}"
            out.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pylist(rows), out / "part-0.parquet")

def run(lake):
    run_id = now()[:19].replace(" ", "T").replace(":", "") + "-" + uuid.uuid4().hex[:6]
    summary = {}
    recover(lake)
    fail_point("after_raw")
    for source in SOURCES:
        start = now()
        try:
            c = process(lake, source, run_id)
        except Exception as e:
            with lake.db:
                lake.db.execute("INSERT INTO runs(run_id,source,start_time,end_time,status,error) VALUES(?,?,?,?,?,?)",
                                (run_id, source, start, now(), "FAILED", str(e)[:500]))
            export_ops(lake)
            raise
        if c is None:
            continue
        summary[source] = c
        status = "SUCCEEDED_WITH_QUARANTINE" if c["rejected"] or c["bad_files"] else "SUCCEEDED"
        note = f"{c['bad_files']} file(s) quarantined" if c["bad_files"] else None
        with lake.db:
            lake.db.execute("INSERT INTO runs VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                            (run_id, source, start, now(), status, c["input"], c["accepted"], c["rejected"], c["duplicate"], c["inserted"], note))
    export_ops(lake)
    return summary

def rebuild(lake):
    """Disaster recovery: drop curated and reprocess every retained raw file in arrival order."""
    shutil.rmtree(lake.root / "curated")
    (lake.root / "curated").mkdir()
    with lake.db:
        lake.db.execute("UPDATE files SET status='LANDED', processed_ts=NULL WHERE status='PROCESSED'")
    return run(lake)
