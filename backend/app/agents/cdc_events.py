"""Decodes Datastream's Avro change files into events that can be compared, ordered and written.

Two facts about MySQL events shape this module. Both are visible in real files (tests/fixtures/datastream):

- The documented ``sort_keys`` start with the source timestamp, which MySQL takes when a statement *starts*. A statement
  that waits for a lock can therefore commit later with an earlier timestamp. The binlog file number and position follow
  commit order, so events are ordered by those two only.
- Every row changed by one binlog event carries the same position. Two different events for one key at one position
  cannot be ordered, and the consumer then reads the current row from the source instead of guessing.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import IO, Any, NamedTuple

import fastavro

from app.agents.cdc_transactions import CdcConsistencyError
from app.agents.values import jsonable
from app.schemas.inventory import parse_enum_values

_LOG_NAME = re.compile(r"^(.+)\.(\d+)$")
_BINARY_TYPES = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}
_DELETES = {"DELETE", "UPDATE-DELETE"}
_UPSERTS = {"INSERT", "UPDATE-INSERT"}


class SourceOrder(NamedTuple):
    """Commit order on one MySQL server. Compared as numbers, so ``bin.1000000`` follows ``bin.999999``."""

    seq: int
    pos: int


def split_log_file(log_file: str) -> tuple[str, int]:
    m = _LOG_NAME.match(log_file)
    if m is None:
        raise CdcConsistencyError(f"Cannot read a sequence number from binlog file name '{log_file}'.")
    return m.group(1), int(m.group(2))


def source_order(log_file: str, log_pos: int) -> SourceOrder:
    return SourceOrder(split_log_file(log_file)[1], int(log_pos))


@dataclass(frozen=True)
class ChangeEvent:
    table: str
    database: str
    change_type: str  # INSERT | UPDATE-INSERT | UPDATE-DELETE | DELETE
    log_file: str
    log_pos: int
    source_time: datetime
    payload: dict[str, Any]

    @property
    def is_delete(self) -> bool:
        return self.change_type in _DELETES

    @property
    def order(self) -> SourceOrder:
        return source_order(self.log_file, self.log_pos)

    @property
    def source_op(self) -> str:
        return {"INSERT": "INSERT", "DELETE": "DELETE"}.get(self.change_type, "UPDATE")


class ChangeFile:
    """One Avro file. Iterating yields events lazily; ``skipped_backfill`` counts rows that carry no position."""

    def __init__(self, stream: IO[bytes]):
        try:
            self._reader = fastavro.reader(stream)
            payload = next(f for f in self._reader.writer_schema["fields"] if f["name"] == "payload")
            self.columns = [f["name"] for f in payload["type"]["fields"]]
        except (ValueError, EOFError, StopIteration, KeyError, TypeError) as exc:
            raise CdcConsistencyError(f"Not a Datastream Avro file: {type(exc).__name__}: {exc}") from exc
        self.skipped_backfill = 0

    def __iter__(self) -> Iterator[ChangeEvent]:
        for record in self._reader:
            meta = record["source_metadata"]
            method = str(record.get("read_method") or "")
            # Binlog mode and GTID mode name these fields differently.
            log_file = meta.get("log_file") or meta.get("binlog_file")
            log_pos = meta.get("log_position") if meta.get("log_file") else meta.get("binlog_position")
            if not log_file:
                if "backfill" in method or method.endswith("dump"):
                    self.skipped_backfill += 1  # the bulk loader copies existing rows
                    continue
                raise CdcConsistencyError("Change event has no binlog position. Is the stream reading from MySQL?")
            change_type = str(meta.get("change_type") or "").upper()
            if change_type not in _DELETES | _UPSERTS:
                raise CdcConsistencyError(f"Unknown change type '{change_type}' in a change file.")
            yield ChangeEvent(
                table=str(meta["table"]),
                database=str(meta["database"]),
                change_type=change_type,
                log_file=str(log_file),
                log_pos=int(log_pos or 0),
                source_time=record["source_timestamp"],
                payload=record["payload"],
            )


# ------------------------------------------------------------------------------ values
def select_form(columns: list[Mapping[str, Any]]) -> dict[str, Callable[[Any], Any]]:
    """Functions that turn Avro values into what a MySQL SELECT returns, so bulk load and CDC share all converters."""
    out: dict[str, Callable[[Any], Any]] = {}
    for col in columns:
        fn = _normalizer(str(col.get("data_type") or "").lower(), str(col.get("source_type") or ""))
        out[col["name"]] = _keep_null(fn) if fn else (lambda v: v)
    return out


def _keep_null(fn: Callable[[Any], Any]) -> Callable[[Any], Any]:
    return lambda v: None if v is None else fn(v)


def _normalizer(kind: str, column_type: str) -> Callable[[Any], Any] | None:
    ctype = column_type.lower()
    if kind in _BINARY_TYPES:
        return lambda v: bytes.fromhex(v) if isinstance(v, str) else v
    if kind == "bit":
        m = re.search(r"\((\d+)\)", ctype)
        size = ((int(m.group(1)) if m else 1) + 7) // 8
        return lambda v: int(v).to_bytes(size, "big")
    if kind == "date":
        return lambda v: _naive_utc(v).date() if isinstance(v, datetime) else v
    if kind in ("datetime", "timestamp"):
        return _naive_utc
    if kind == "time":
        return lambda v: timedelta(microseconds=v) if isinstance(v, int) else v
    if kind == "float":
        m = re.search(r"\(\d+,(\d+)\)", ctype)
        if m:  # FLOAT(M,D) prints D decimals
            digits = int(m.group(1))
            return lambda v: float(f"{v:.{digits}f}")
        return lambda v: float(f"{v:.6g}")  # MySQL prints single precision with six significant digits
    if kind == "bigint":
        return lambda v: int(Decimal(v)) if isinstance(v, str) else v  # unsigned values arrive as text
    if kind == "decimal":
        return lambda v: Decimal(v) if isinstance(v, str) else v
    if kind == "json":
        return lambda v: v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, default=str)
    if kind == "set":
        labels = tuple(parse_enum_values(column_type))
        return lambda v: ",".join(m for m in labels if m in v.split(",")) if v else v
    return None


def _naive_utc(v: Any) -> Any:
    if isinstance(v, dict) and "timestamp" in v:  # {"timestamp": ..., "offset": ...}
        v = v["timestamp"]
    if isinstance(v, datetime) and v.tzinfo is not None:
        return v.astimezone(timezone.utc).replace(tzinfo=None)
    return v


def row_digest(is_delete: bool, values: dict[str, Any]) -> str:
    """Tells a repeated delivery from a different change at the same position. Deletes of one key are all alike."""
    if is_delete:
        return "delete"
    raw = json.dumps([[k, jsonable(values[k])] for k in sorted(values)], ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()
