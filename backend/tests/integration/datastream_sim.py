"""Plays Datastream's part locally: reads the real binlog of a test server and writes Datastream-style Avro files.

It delivers what Datastream allows: every change at least once, in no particular order, spread over many files.
"""
from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pymysql
from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.row_event import DeleteRowsEvent, UpdateRowsEvent, WriteRowsEvent

from tests.datastream_files import Change, Column, scramble, write_file
from tests.integration.conftest import mysql_args


class DatastreamSimulator:
    def __init__(self, root: Path, database: str, start: tuple[str, int], seed: int = 1):
        self.root, self.database, self.position = root, database, start
        self.rng = random.Random(seed)
        self.delivered: list[Change] = []

    def capture(self) -> list[Change]:
        """Read everything written since the last call. Column types are looked up as of now."""
        reader = BinLogStreamReader(
            connection_settings=mysql_args(), server_id=self.rng.randint(10_000, 2**31), blocking=False,
            log_file=self.position[0], log_pos=self.position[1], resume_stream=True, only_schemas=[self.database],
            only_events=[WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent],
        )
        out: list[Change] = []
        try:
            for ev in reader:
                at = datetime.fromtimestamp(ev.timestamp, tz=timezone.utc)
                keys = ev.primary_key if isinstance(ev.primary_key, tuple) else (ev.primary_key,)
                for row in ev.rows:
                    def add(kind: str, values: dict[str, Any]) -> None:
                        out.append(Change(ev.table, kind, reader.log_file, ev.packet.log_pos, dict(values), at))

                    if isinstance(ev, UpdateRowsEvent):
                        before, after = row["before_values"], row["after_values"]
                        if any(before[k] != after[k] for k in keys):
                            add("UPDATE-DELETE", before)
                        add("UPDATE-INSERT", after)
                    else:
                        add("INSERT" if isinstance(ev, WriteRowsEvent) else "DELETE", row["values"])
            self.position = (reader.log_file, reader.log_pos)
        finally:
            reader.close()
        return out

    def deliver(self, changes: list[Change] | None = None, *, files: int = 4, repeat: float = 0.3) -> None:
        """Write the changes in random order with repetitions; some older changes are delivered again, too."""
        new = self.capture() if changes is None else changes
        old = self.rng.sample(self.delivered, min(20, len(self.delivered)))
        self.delivered += new
        columns = self._columns()
        by_shape: dict[tuple[str, tuple[str, ...]], list[Change]] = {}
        for c in [*new, *old]:
            by_shape.setdefault((c.table, tuple(c.row)), []).append(c)
        for (table, names), group in by_shape.items():
            if table not in columns:
                continue
            types, key = columns[table]
            shape = [types.get(n, Column(n, "varchar", "varchar(255)")) for n in names]
            for part in scramble([_plain(c, types) for c in group], self.rng, files=files, repeat=repeat):
                write_file(self.root, self.database, table, shape, key, part)

    def _columns(self) -> dict[str, tuple[dict[str, Column], list[str]]]:
        out: dict[str, tuple[dict[str, Column], list[str]]] = {}
        db = pymysql.connect(**mysql_args())
        try:
            with db.cursor() as cur:
                cur.execute(
                    "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, COLUMN_KEY FROM INFORMATION_SCHEMA.COLUMNS "
                    "WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION", (self.database,),
                )
                for table, name, kind, ctype, key in cur.fetchall():
                    types, pk = out.setdefault(table, ({}, []))
                    types[name] = Column(name, kind, ctype.decode() if isinstance(ctype, bytes) else ctype)
                    if key == "PRI":
                        pk.append(name)
        finally:
            db.close()
        return out


def _plain(c: Change, types: dict[str, Column]) -> Change:
    """Undo what the binlog library does differently from Datastream."""
    row = {}
    for name, v in c.row.items():
        col = types.get(name)
        kind = col.data_type if col else "varchar"
        if v is None:
            row[name] = None
        elif kind == "json":
            row[name] = json.dumps(_text(v), ensure_ascii=False)
        elif kind == "set":
            row[name] = ",".join(sorted(v))
        elif kind == "time" and v < timedelta(0) and v % timedelta(seconds=1):
            # The library misreads the fraction of a negative TIME: -01.250 becomes -01.750.
            whole = -(-v // timedelta(seconds=1))
            fraction = -v % timedelta(seconds=1)
            row[name] = timedelta(seconds=whole) - (timedelta(seconds=1) - fraction)
        elif kind == "bit":
            row[name] = int(v, 2) if isinstance(v, str) else v
        elif kind == "binary":
            row[name] = bytes(v).ljust(int(col.source_type[7:-1]), b"\0")  # type: ignore[union-attr]
        else:
            row[name] = v
    return Change(c.table, c.kind, c.log_file, c.log_pos, row, c.at)


def _text(v: Any) -> Any:
    if isinstance(v, bytes):
        return v.decode()
    if isinstance(v, dict):
        return {_text(k): _text(x) for k, x in v.items()}
    return [_text(x) for x in v] if isinstance(v, list) else v
