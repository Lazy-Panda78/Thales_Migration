"""SQLite source adapter (stdlib sqlite3). Migrates any local .db / .sqlite / .sqlite3 database to Cloud Spanner."""
from __future__ import annotations

import os
import random
import sqlite3
import threading
from typing import Any, Sequence

from app.connectors import sql_builders as sb
from app.connectors.base import AggSpec


class SQLiteSource:
    engine = "sqlite"

    def __init__(self, database: str):
        self.database = database
        self._conn: sqlite3.Connection | None = None
        self._lock = threading.Lock()

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> "SQLiteSource":
        db_path = (cfg.get("database") or cfg.get("file_path") or "").strip()
        if not db_path:
            raise ValueError("SQLite requires a database file path (e.g. ./state.db or C:/path/to/app.sqlite3).")
        return cls(database=db_path)

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            if self.database != ":memory:" and not os.path.exists(self.database):
                raise FileNotFoundError(f"SQLite database file not found: {self.database}")
            self._conn = sqlite3.connect(self.database, check_same_thread=False)
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = None

    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        with self._lock:
            cur = self.conn.cursor()
            try:
                cur.execute(sql, tuple(params or ()))
                cols = [d[0] for d in (cur.description or [])]
                return [dict(zip(cols, row)) for row in cur.fetchall()]
            finally:
                cur.close()

    def query_tuples(self, sql: str, params: Sequence[Any] | None = None) -> list[tuple]:
        with self._lock:
            cur = self.conn.cursor()
            try:
                cur.execute(sql, tuple(params or ()))
                return list(cur.fetchall())
            finally:
                cur.close()

    def scalar(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        rows = self.query_tuples(sql, params)
        return rows[0][0] if rows else None

    def list_databases(self) -> list[str]:
        return [self.database] if self.database else []

    def ping(self) -> dict[str, Any]:
        ver = str(self.scalar("SELECT sqlite_version()"))
        rows = self.query_tuples(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        table_names = [str(r[0]) for r in rows]
        return {
            "ok": True,
            "engine": "sqlite",
            "version": ver,
            "flavor": "SQLite",
            "database": self.database,
            "tables": len(table_names),
            "table_names": table_names[:25],
        }

    # ------------------------------------------------------------------ data access
    def count(self, table: str) -> int:
        return int(self.scalar(f'SELECT COUNT(*) FROM {sb.quote(table, "sqlite")}') or 0)

    def pk_min_max(self, table: str, column: str) -> tuple[Any, Any]:
        c = sb.quote(column, "sqlite")
        rows = self.query_tuples(f'SELECT MIN({c}), MAX({c}) FROM {sb.quote(table, "sqlite")}')
        return rows[0][0], rows[0][1]

    def fetch_chunk(
        self,
        table: str,
        columns: list[str],
        pk: list[str],
        after: Sequence[Any] | None = None,
        lower: Any = None,
        upper: Any = None,
        limit: int = 1000,
        binary_order: bool = False,
        string_pk: Sequence[bool] | None = None,
    ) -> list[tuple]:
        binary = [bool(binary_order and s) for s in (string_pk or [False] * len(pk))]
        sql, params = sb.build_range_select(
            table,
            columns,
            pk,
            named=False,
            after=after,
            lower=lower,
            upper=upper,
            limit=limit,
            binary=binary,
            dialect="sqlite",
            placeholder="?",
        )
        return self.query_tuples(sql, params.values)

    def fetch_by_keys(self, table: str, columns: list[str], pk: list[str], keys: list[Sequence[Any]]) -> list[tuple]:
        if not keys:
            return []
        sql = sb.build_key_lookup(table, columns, pk, len(keys), dialect="sqlite", placeholder="?")
        flat = [v for k in keys for v in k]
        return self.query_tuples(sql, flat)

    def aggregates(self, table: str, specs: list[AggSpec]) -> dict[str, Any]:
        sql, keys = sb.build_aggregate_select(table, specs, dialect="sqlite")
        row = self.query_tuples(sql)[0]
        return dict(zip(keys, row))

    def group_counts(self, table: str, column: str) -> dict[Any, int]:
        sql = sb.build_group_counts(table, column, dialect="sqlite")
        return {r[0]: int(r[1]) for r in self.query_tuples(sql)}

    def orphan_count(self, table: str, columns: list[str], ref_table: str, ref_columns: list[str]) -> int:
        sql = sb.build_orphan_key_count(table, columns, ref_table, ref_columns, dialect="sqlite")
        return int(self.scalar(sql) or 0)

    def sample_keys(self, table: str, pk: list[str], n: int, int_pk: bool) -> list[tuple]:
        cols = ", ".join(sb.quote(c, "sqlite") for c in pk)
        t = sb.quote(table, "sqlite")
        order_asc = ", ".join(sb.quote(c, "sqlite") for c in pk)
        order_desc = ", ".join(f'{sb.quote(c, "sqlite")} DESC' for c in pk)
        keys: list[tuple] = []
        keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY {order_asc} LIMIT 2")
        keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY {order_desc} LIMIT 2")
        remaining = max(0, n - len(keys))
        if remaining and int_pk:
            lo, hi = self.pk_min_max(table, pk[0])
            if lo is not None and hi is not None and hi > lo:
                rng = random.Random(42)
                c0 = sb.quote(pk[0], "sqlite")
                for _ in range(remaining):
                    r = rng.randint(int(lo), int(hi))
                    keys += self.query_tuples(
                        f"SELECT {cols} FROM {t} WHERE {c0} >= ? ORDER BY {order_asc} LIMIT 1", (r,)
                    )
        elif remaining:
            keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY RANDOM() LIMIT ?", (remaining,))
        seen, unique = set(), []
        for k in keys:
            if k not in seen:
                seen.add(k)
                unique.append(tuple(k))
        return unique

    def binlog_position(self) -> dict[str, Any] | None:
        return None

    def server_variables(self, names: Sequence[str]) -> dict[str, str]:
        ver = str(self.scalar("SELECT sqlite_version()"))
        return {"version": ver, "journal_mode": str(self.scalar("PRAGMA journal_mode") or "")}

    def is_read_only(self) -> bool:
        return str(self.scalar("PRAGMA query_only") or "0") in ("1", "on", "true")

    def set_read_only(self, enabled: bool) -> None:
        self.query_tuples(f"PRAGMA query_only = {'ON' if enabled else 'OFF'}")
