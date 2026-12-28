"""S3 zone layout and ledger. Local folders stand in for S3, SQLite for DynamoDB."""
import hashlib, json, os, shutil, sqlite3, uuid
from datetime import datetime, timezone
from pathlib import Path

def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")

def fail_point(name):
    if os.environ.get("METROMART_FAIL_AT") == name:
        raise RuntimeError(f"injected failure at {name}")

class Lake:
    def __init__(self, root):
        self.root = Path(root)
        for zone in ("raw", "curated", "quarantine", "stream", "staging"):
            (self.root / zone).mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.root / "ledger.db")
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS files(file_id INTEGER PRIMARY KEY, source TEXT, object_key TEXT UNIQUE,
            sha256 TEXT, arrival_ts TEXT, status TEXT, row_count INTEGER, note TEXT, processed_ts TEXT);
        CREATE TABLE IF NOT EXISTS runs(run_id TEXT, source TEXT, start_time TEXT, end_time TEXT, status TEXT,
            input_count INTEGER, accepted_count INTEGER, rejected_count INTEGER, duplicate_count INTEGER,
            inserted_count INTEGER, error TEXT, PRIMARY KEY(run_id, source));
        CREATE TABLE IF NOT EXISTS seen_events(event_id TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS checkpoints(shard INTEGER PRIMARY KEY, sequence INTEGER);
        CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value TEXT);
        """)

    def land(self, path, source):
        """Copy an arrival into raw/ under a new key. Never overwrites; identical content is not reprocessed."""
        path = Path(path)
        sha = hashlib.sha256(path.read_bytes()).hexdigest()
        with self.db:
            dup = self.db.execute("SELECT 1 FROM files WHERE source=? AND sha256=? AND status IN ('LANDED','PROCESSED')",
                                  (source, sha)).fetchone()
            key = f"raw/source={source}/ingest_date={now()[:10]}/{uuid.uuid4().hex[:8]}_{path.name}"
            (self.root / key).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, self.root / key)
            status = "DUPLICATE_FILE" if dup else "LANDED"
            self.db.execute("INSERT INTO files(source,object_key,sha256,arrival_ts,status) VALUES(?,?,?,?,?)",
                            (source, key, sha, now(), status))
        return status

    def quarantine(self, name, records):
        if records:
            p = self.root / "quarantine" / name
            p.parent.mkdir(parents=True, exist_ok=True)
            with open(p, "a") as f:
                f.writelines(json.dumps(r) + "\n" for r in records)
