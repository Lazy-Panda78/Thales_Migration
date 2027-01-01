"""Collects real Datastream files that settle what the published samples leave open.

It creates a small database on a MySQL server of yours, changes it while a stream copies it, and downloads the files:

- whether all changes of one transaction share a binlog position, or only those of one statement
- how JSON, SET, unsigned and fractional values are written
- where a stream really begins when it is given a start position
- how long a change takes to reach the bucket

Datastream and Cloud Storage charge for this (a few MB). Nothing runs without --project and a matching --confirm-project.
The script creates and deletes only the database and stream whose names it prints. The bucket, both connection profiles
and network access must already exist (deploy/managed_cdc). MySQL credentials come from MYSQL_* variables.

    python -m scripts.capture_datastream_fixtures --project my-test-project --confirm-project my-test-project \\
        --location europe-west1 --source-profile mysql --destination-profile bucket --bucket my-cdc-bucket --out ./captured
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pymysql

from app.agents.cdc_events import ChangeFile
from app.connectors.datastream_client import DatastreamControl
from app.connectors.object_store import GcsObjectStore

TABLE = (
    "CREATE TABLE sample (id INT PRIMARY KEY, label VARCHAR(40), j JSON, s SET('p','q','r'), u BIGINT UNSIGNED,"
    " t TIME(3), dt DATETIME(6), f FLOAT, b BIT(9))"
)


def changes(cur) -> None:
    cur.execute("INSERT INTO sample (id, label) VALUES (1, 'autocommit'), (2, 'same statement')")
    cur.execute("BEGIN")
    cur.execute("INSERT INTO sample (id, label) VALUES (3, 'transaction, statement 1')")
    cur.execute("INSERT INTO sample (id, label) VALUES (4, 'transaction, statement 2')")
    cur.execute("UPDATE sample SET label = 'transaction, statement 3' WHERE id = 3")
    cur.execute("COMMIT")
    cur.execute(
        "INSERT INTO sample VALUES (5, 'types', '{\"a\": [1, 1.5, null], \"u\": \"\\u00fc\"}', 'r,p', 18446744073709551615,"
        " '-01:02:03.250', '2026-01-02 03:04:05.678901', 12.34, b'100000001')"
    )
    cur.execute("UPDATE sample SET id = 6 WHERE id = 5")
    cur.execute("UPDATE sample SET id = id + 1 ORDER BY id DESC")
    cur.execute("DELETE FROM sample WHERE id = 2")


def report(files: list[Path]) -> dict:
    events = []
    for path in files:
        with path.open("rb") as fh:
            for ev in ChangeFile(fh):
                events.append(ev)
    positions = {
        str(ev.payload.get("label")): f"{ev.log_file}:{ev.log_pos}" for ev in events if ev.change_type in ("INSERT", "UPDATE-INSERT")
    }
    typed = next((ev.payload for ev in events if ev.payload.get("label") == "types"), {})
    one, two = positions.get("transaction, statement 1"), positions.get("transaction, statement 2")
    return {
        "events": len(events),
        "saw_change_from_before_the_start_position": "before the start position" in positions,
        "statements_of_one_transaction_share_a_position": None if None in (one, two) else one == two,
        "positions": positions,
        "typed_row": {k: repr(v) for k, v in typed.items()},
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("project", "confirm-project", "location", "source-profile", "destination-profile", "bucket", "out"):
        ap.add_argument(f"--{name}", required=True)
    ap.add_argument("--timeout", type=int, default=1200, help="seconds to wait for the files")
    a = ap.parse_args()
    if a.project != a.confirm_project:
        ap.error("--confirm-project must repeat --project")
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=False)

    run = f"cdc_capture_{uuid.uuid4().hex[:8]}"
    stream_id, prefix = run.replace("_", "-"), f"{run}/"
    print(f"Project {a.project}: stream {stream_id}, database {run}, files below gs://{a.bucket}/{prefix}", flush=True)
    db = pymysql.connect(
        host=os.environ["MYSQL_HOST"], port=int(os.environ.get("MYSQL_PORT", "3306")), user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"], autocommit=True,
    )
    control = DatastreamControl(
        project=a.project, location=a.location, source_profile=a.source_profile,
        destination_profile=a.destination_profile, rotation_seconds=15, rotation_mb=1,
    )
    store = GcsObjectStore(a.bucket, project=a.project)
    stream = None
    try:
        with db.cursor() as cur:
            cur.execute(f"CREATE DATABASE `{run}`")
            cur.execute(f"USE `{run}`")
            cur.execute(TABLE)
            cur.execute("INSERT INTO sample (id, label) VALUES (100, 'before the start position')")
            cur.execute("SHOW MASTER STATUS")
            log_file, log_pos = cur.fetchone()[:2]
            stream = control.create(stream_id, database=run, tables=["sample"], path=f"/{prefix}")
            control.run_from(stream, log_file, int(log_pos))
            deadline = time.monotonic() + a.timeout
            while (state := control.status(stream).state) != "RUNNING":
                if time.monotonic() > deadline:
                    raise TimeoutError(f"The stream is still {state}: {control.status(stream).errors}")
                time.sleep(10)
            changes(cur)
        written = datetime.now(timezone.utc)
        files: dict[str, Path] = {}
        first_seen: float | None = None
        quiet = time.monotonic()
        while time.monotonic() < deadline and not (files and time.monotonic() - quiet > 120):
            for obj in store.list(prefix):
                if obj.name in files:
                    continue
                path = out / f"{len(files):03d}.avro"
                with store.open(obj.name, obj.generation) as src:
                    path.write_bytes(src.read())
                files[obj.name] = path
                quiet = time.monotonic()
                first_seen = first_seen or (obj.created_at - written).total_seconds()
            time.sleep(5)
        result = {
            **report(list(files.values())),
            "start_position": f"{log_file}:{log_pos}",
            "object_names": list(files),
            "seconds_until_first_file": first_seen,
            "freshness_metric_seconds": control.freshness_seconds(stream),
        }
        (out / "report.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
        print(json.dumps(result, indent=2, default=str))
        return 0 if files else 1
    finally:
        if stream is not None:
            control.delete(stream)
        with db.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS `{run}`")
        db.close()
        print(f"Removed stream {stream_id} and database {run}. Captured files stay in the bucket below {prefix}", flush=True)


if __name__ == "__main__":
    sys.exit(main())
