"""Writes change files in the layout and Avro schema of real Datastream files (see tests/fixtures/datastream).

JSON as text and SET as a comma-separated string are assumptions; the published files contain neither type.
"""
from __future__ import annotations

import random
import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import fastavro

_BYTES = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}
_MICROS = {"logicalType": "timestamp-micros", "type": "long"}


@dataclass(frozen=True)
class Column:
    name: str
    data_type: str
    source_type: str


@dataclass(frozen=True)
class Change:
    table: str
    kind: str  # INSERT | UPDATE-INSERT | UPDATE-DELETE | DELETE | BACKFILL
    log_file: str | None
    log_pos: int
    row: dict[str, Any]
    at: datetime


def avro_type(c: Column) -> Any:
    kind, ctype = c.data_type.lower(), c.source_type.lower()
    if kind in ("tinyint", "smallint", "mediumint", "int", "year"):
        return "long" if kind == "int" and "unsigned" in ctype else "int"
    if kind == "bigint":
        return {"type": "string", "logicalType": "number"} if "unsigned" in ctype else "long"
    if kind == "bit":
        return "long"
    if kind in ("float", "double"):
        return kind
    if kind == "decimal":
        precision, scale = (int(x) for x in ctype.split("(")[1].split(")")[0].split(","))
        return {"type": "bytes", "logicalType": "decimal", "precision": precision, "scale": scale}
    if kind in ("date", "datetime", "timestamp"):
        return _MICROS
    if kind == "time":
        return {"type": "long", "logicalType": "time-interval-micros"}
    return "string"


def avro_value(c: Column, v: Any) -> Any:
    kind = c.data_type.lower()
    if v is None:
        return None
    if kind in _BYTES:
        return bytes(v).hex()
    if kind == "bigint" and "unsigned" in c.source_type.lower():
        return str(v)
    if kind == "bit":
        return int.from_bytes(v, "big") if isinstance(v, bytes) else int(v)
    if kind == "time" and isinstance(v, timedelta):
        return v // timedelta(microseconds=1)
    if isinstance(v, datetime):
        return v.replace(tzinfo=timezone.utc)
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day, tzinfo=timezone.utc)
    return v


def write_file(
    root: Path, database: str, table: str, columns: Sequence[Column], primary_key: Sequence[str],
    changes: Iterable[Change], *, name: str | None = None, at: datetime | None = None,
) -> Path:
    schema = {
        "type": "record", "name": f"{database}_{table}", "fields": [
            {"name": "uuid", "type": "string"},
            {"name": "read_timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            {"name": "source_timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            {"name": "object", "type": "string"},
            {"name": "read_method", "type": "string"},
            {"name": "stream_name", "type": "string"},
            {"name": "schema_key", "type": "string"},
            {"name": "sort_keys", "type": {"type": "array", "items": ["string", "long"]}},
            {"name": "source_metadata", "type": {"type": "record", "name": "source_metadata", "fields": [
                {"name": "table", "type": "string"},
                {"name": "database", "type": "string"},
                {"name": "primary_keys", "type": {"type": "array", "items": "string"}},
                {"name": "log_file", "type": ["null", "string"]},
                {"name": "log_position", "type": ["null", "long"]},
                {"name": "change_type", "type": ["null", "string"]},
                {"name": "is_deleted", "type": ["null", "boolean"]},
            ]}},
            {"name": "payload", "type": {"type": "record", "name": "payload", "fields": [
                {"name": c.name, "type": ["null", avro_type(c)], "default": None} for c in columns
            ]}},
        ],
    }
    now = datetime.now(timezone.utc)
    records = []
    for ch in changes:
        backfill = ch.kind == "BACKFILL"
        records.append({
            "uuid": str(uuid.uuid4()),
            "read_timestamp": now,
            "source_timestamp": ch.at,
            "object": f"{database}_{table}",
            "read_method": "mysql-backfill-fulldump" if backfill else "mysql-cdc-binlog",
            "stream_name": "projects/0/locations/local/streams/simulated",
            "schema_key": "simulated",
            "sort_keys": [int(ch.at.timestamp() * 1000), ch.log_file or "", ch.log_pos],
            "source_metadata": {
                "table": table, "database": database, "primary_keys": list(primary_key), "log_file": ch.log_file,
                "log_position": ch.log_pos, "change_type": "INSERT" if backfill else ch.kind,
                "is_deleted": ch.kind in ("DELETE", "UPDATE-DELETE"),
            },
            "payload": {c.name: avro_value(c, ch.row.get(c.name)) for c in columns},
        })
    folder = root / f"{database}_{table}" / (at or now).strftime("%Y/%m/%d/%H/%M")
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name or uuid.uuid4().hex}_mysql-cdc-binlog.avro"
    part = path.with_suffix(".part")
    with part.open("wb") as fh:
        fastavro.writer(fh, schema, records)
    part.rename(path)  # objects appear complete, as in Cloud Storage
    return path


def scramble(changes: Sequence[Change], rng: random.Random, *, files: int = 4, repeat: float = 0.3) -> list[list[Change]]:
    """Deliver changes the way Datastream may: repeated, in any order, spread over several files."""
    events = [*changes, *(c for c in changes if rng.random() < repeat)]
    rng.shuffle(events)
    out: list[list[Change]] = [[] for _ in range(files)]
    for e in events:
        rng.choice(out).append(e)
    return [f for f in out if f]
