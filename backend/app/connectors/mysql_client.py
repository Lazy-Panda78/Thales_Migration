"""MySQL source adapter (PyMySQL). One instance per thread; connections are opened lazily."""
from __future__ import annotations

import random
import ssl
import threading
from contextlib import contextmanager
from typing import Any, Iterator, Sequence

import pymysql
import pymysql.cursors

from app.config import Settings
from app.connectors import sql_builders as sb
from app.connectors.base import ROW_COUNT_KEY, AggSpec


class MySQLSource:
    engine = "mysql"

    def __init__(
        self, host: str, port: int, user: str, password: str, database: str,
        ssl_ca: str | None = None, ssl_enabled: bool = False, connect_timeout: int = 10, read_timeout: int = 600,
    ):
        self.host, self.port, self.user, self._password = host, port, user, password
        self.database = database
        self.ssl_ca = ssl_ca
        self.ssl_enabled = bool(ssl_enabled or ssl_ca)
        self.connect_timeout, self.read_timeout = connect_timeout, read_timeout
        self._conn: pymysql.connections.Connection | None = None
        self._lock = threading.Lock()

    @classmethod
    def from_settings(cls, s: Settings, database: str | None = None) -> "MySQLSource":
        return cls(
            host=s.mysql_host, port=s.mysql_port, user=s.mysql_user,
            password=s.mysql_password.get_secret_value(), database=database or s.mysql_database,
            ssl_ca=s.mysql_ssl_ca, ssl_enabled=bool(s.mysql_ssl_ca),
            connect_timeout=s.mysql_connect_timeout, read_timeout=s.mysql_read_timeout,
        )

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> "MySQLSource":
        return cls(
            host=cfg["host"],
            port=int(cfg["port"]),
            user=cfg["user"],
            password=cfg.get("password") or "",
            database=cfg.get("database") or "",
            ssl_ca=cfg.get("ssl_ca") or None,
            ssl_enabled=bool(cfg.get("ssl_enabled") or cfg.get("ssl_ca")),
            connect_timeout=int(cfg.get("connect_timeout", 10)),
            read_timeout=int(cfg.get("read_timeout", 600)),
        )

    # ------------------------------------------------------------------ connection
    def _connect(self) -> pymysql.connections.Connection:
        kwargs: dict[str, Any] = dict(
            host=self.host, port=self.port, user=self.user, password=self._password,
            charset="utf8mb4", connect_timeout=self.connect_timeout, read_timeout=self.read_timeout,
            autocommit=True, init_command="SET time_zone = '+00:00'",
        )
        if self.database:
            kwargs["database"] = self.database
        if self.ssl_ca:
            kwargs["ssl"] = {"ca": self.ssl_ca}
        elif self.ssl_enabled:
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            kwargs["ssl"] = ctx
        return pymysql.connect(**kwargs)

    @property
    def conn(self) -> pymysql.connections.Connection:
        if self._conn is None or not self._conn.open:
            self._conn = self._connect()
        return self._conn

    @contextmanager
    def cursor(self, dict_rows: bool = False) -> Iterator[Any]:
        with self._lock:
            try:
                self.conn.ping(reconnect=True)
            except pymysql.err.Error:
                self._conn = self._connect()
            cur = self.conn.cursor(pymysql.cursors.DictCursor if dict_rows else pymysql.cursors.Cursor)
            try:
                yield cur
            finally:
                cur.close()

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = None

    # ------------------------------------------------------------------ generic
    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        with self.cursor(dict_rows=True) as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())

    def query_tuples(self, sql: str, params: Sequence[Any] | None = None) -> list[tuple]:
        with self.cursor() as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())

    def scalar(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        rows = self.query_tuples(sql, params)
        return rows[0][0] if rows else None

    def list_databases(self) -> list[str]:
        system_dbs = {"information_schema", "mysql", "performance_schema", "sys"}
        rows = self.query_tuples("SHOW DATABASES")
        return sorted(str(r[0]) for r in rows if str(r[0]).lower() not in system_dbs)

    def ping(self) -> dict[str, Any]:
        row = self.query("SELECT VERSION() AS version, @@version_comment AS comment, DATABASE() AS db")[0]
        table_rows = self.query_tuples(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
            (self.database,),
        )
        table_names = [str(r[0]) for r in table_rows]
        return {
            "ok": True,
            "version": row["version"],
            "flavor": row["comment"],
            "database": row["db"] or self.database,
            "tables": len(table_names),
            "table_names": table_names[:25],
        }

    # ------------------------------------------------------------------ data access
    def count(self, table: str) -> int:
        return int(self.scalar(f"SELECT COUNT(*) FROM {sb.quote(table)}") or 0)

    def pk_min_max(self, table: str, column: str) -> tuple[Any, Any]:
        c = sb.quote(column)
        rows = self.query_tuples(f"SELECT MIN({c}), MAX({c}) FROM {sb.quote(table)}")
        return rows[0][0], rows[0][1]

    def fetch_chunk(
        self, table: str, columns: list[str], pk: list[str], after: Sequence[Any] | None = None,
        lower: Any = None, upper: Any = None, limit: int = 1000, binary_order: bool = False,
        string_pk: Sequence[bool] | None = None,
    ) -> list[tuple]:
        binary = [bool(binary_order and s) for s in (string_pk or [False] * len(pk))]
        sql, params = sb.build_range_select(
            table, columns, pk, named=False, after=after, lower=lower, upper=upper, limit=limit, binary=binary,
        )
        return self.query_tuples(sql, params.values)

    def fetch_by_keys(self, table: str, columns: list[str], pk: list[str], keys: list[Sequence[Any]]) -> list[tuple]:
        if not keys:
            return []
        sql = sb.build_key_lookup(table, columns, pk, len(keys))
        flat = [v for k in keys for v in k]
        return self.query_tuples(sql, flat)

    def aggregates(self, table: str, specs: list[AggSpec]) -> dict[str, Any]:
        sql, keys = sb.build_aggregate_select(table, specs, dialect="mysql")
        row = self.query_tuples(sql)[0]
        return dict(zip(keys, row))

    def group_counts(self, table: str, column: str) -> dict[Any, int]:
        return {r[0]: int(r[1]) for r in self.query_tuples(sb.build_group_counts(table, column))}

    def orphan_count(self, table: str, columns: list[str], ref_table: str, ref_columns: list[str]) -> int:
        return int(self.scalar(sb.build_orphan_count(table, columns, ref_table, ref_columns)) or 0)

    def sample_keys(self, table: str, pk: list[str], n: int, int_pk: bool) -> list[tuple]:
        """Boundary keys + random keys. Uses index seeks (no ORDER BY RAND on big tables)."""
        cols = ", ".join(sb.quote(c) for c in pk)
        t = sb.quote(table)
        order_asc = ", ".join(sb.quote(c) for c in pk)
        order_desc = ", ".join(f"{sb.quote(c)} DESC" for c in pk)
        keys: list[tuple] = []
        keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY {order_asc} LIMIT 2")
        keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY {order_desc} LIMIT 2")
        remaining = max(0, n - len(keys))
        if remaining and int_pk:
            lo, hi = self.pk_min_max(table, pk[0])
            if lo is not None and hi is not None and hi > lo:
                rng = random.Random(42)
                c0 = sb.quote(pk[0])
                for _ in range(remaining):
                    r = rng.randint(int(lo), int(hi))
                    keys += self.query_tuples(f"SELECT {cols} FROM {t} WHERE {c0} >= %s ORDER BY {order_asc} LIMIT 1", (r,))
        elif remaining:
            total = self.count(table)
            if total <= 200_000:
                keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY RAND(42) LIMIT %s", (remaining,))
            else:
                step = max(1, total // remaining)
                keys += self.query_tuples(
                    f"SELECT {cols} FROM (SELECT {cols}, ROW_NUMBER() OVER (ORDER BY {order_asc}) rn FROM {t}) x "
                    f"WHERE MOD(rn, %s) = 0 LIMIT %s", (step, remaining),
                )
        seen, unique = set(), []
        for k in keys:
            if k not in seen:
                seen.add(k)
                unique.append(tuple(k))
        return unique

    # ------------------------------------------------------------------ binlog / cutover
    def binlog_position(self) -> dict[str, Any] | None:
        for stmt in ("SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"):
            try:
                rows = self.query(stmt)
            except pymysql.err.Error:
                continue
            if rows:
                r = rows[0]
                return {
                    "file": r.get("File"), "position": int(r.get("Position") or 0),
                    "gtid_set": (r.get("Executed_Gtid_Set") or "").replace("\n", "") or None,
                }
            return None
        return None

    def write_probe(self, table: str, token: str) -> None:
        """Change one row of the probe table, so its arrival on the target side proves the whole path works."""
        self.query_tuples(f"REPLACE INTO {sb.quote(table)} (id, token) VALUES (1, %s)", (token,))

    def server_variables(self, names: Sequence[str]) -> dict[str, str]:
        placeholders = ", ".join(["%s"] * len(names))
        rows = self.query_tuples(f"SHOW GLOBAL VARIABLES WHERE Variable_name IN ({placeholders})", list(names))
        return {r[0]: r[1] for r in rows}

    def is_read_only(self) -> bool:
        return str(self.scalar("SELECT @@global.read_only")) in ("1", "ON")

    def set_read_only(self, enabled: bool) -> None:
        value = "ON" if enabled else "OFF"
        if enabled:
            self.query_tuples(f"SET GLOBAL read_only = {value}")
        else:
            try:
                self.query_tuples("SET GLOBAL super_read_only = OFF")
            except pymysql.err.Error:
                pass
            self.query_tuples(f"SET GLOBAL read_only = {value}")
