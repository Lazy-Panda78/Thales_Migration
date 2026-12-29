"""Microsoft SQL Server / Azure SQL source adapter (uses pymssql when installed)."""
from __future__ import annotations

import random
import threading
from typing import Any, Sequence

from app.connectors import sql_builders as sb
from app.connectors.base import AggSpec


class MSSQLSource:
    engine = "mssql"

    def __init__(
        self,
        host: str,
        port: int = 1433,
        user: str = "sa",
        password: str = "",
        database: str = "master",
        schema: str = "dbo",
        ssl_enabled: bool = False,
        connect_timeout: int = 10,
        read_timeout: int = 600,
    ):
        self.host, self.port, self.user, self._password = host, int(port), user, password
        self.database = database or "master"
        self.schema = (schema or "dbo").strip() or "dbo"
        self.ssl_enabled = bool(ssl_enabled)
        self.connect_timeout, self.read_timeout = int(connect_timeout), int(read_timeout)
        self._conn: Any = None
        self._lock = threading.Lock()

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> "MSSQLSource":
        return cls(
            host=cfg["host"],
            port=int(cfg.get("port") or 1433),
            user=cfg.get("user") or "sa",
            password=cfg.get("password") or "",
            database=cfg.get("database") or "master",
            schema=cfg.get("schema_name") or cfg.get("schema") or "dbo",
            ssl_enabled=bool(cfg.get("ssl_enabled")),
            connect_timeout=int(cfg.get("connect_timeout", 10)),
            read_timeout=int(cfg.get("read_timeout", 600)),
        )

    def _tref(self, table: str) -> str:
        return f'{sb.quote(self.schema, "mssql")}.{sb.quote(table, "mssql")}'

    def _connect(self) -> Any:
        try:
            import pymssql  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "SQL Server driver 'pymssql' is not installed. Run `pip install pymssql` (or use Offline DDL Import with T-SQL dialect)."
            ) from exc
        return pymssql.connect(
            server=self.host,
            port=self.port,
            user=self.user,
            password=self._password,
            database=self.database,
            login_timeout=self.connect_timeout,
            timeout=self.read_timeout,
            autocommit=True,
        )

    @property
    def conn(self) -> Any:
        if self._conn is None:
            self._conn = self._connect()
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
            cur = self.conn.cursor(as_dict=True)
            try:
                cur.execute(sql, tuple(params or ()))
                return list(cur.fetchall())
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
        rows = self.query_tuples(
            "SELECT name FROM sys.databases WHERE name NOT IN ('master','tempdb','model','msdb') ORDER BY name"
        )
        return [str(r[0]) for r in rows]

    def ping(self) -> dict[str, Any]:
        ver = str(self.scalar("SELECT @@VERSION") or "").splitlines()[0]
        rows = self.query_tuples(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
            (self.schema,),
        )
        names = [str(r[0]) for r in rows]
        return {
            "ok": True,
            "engine": "mssql",
            "version": ver,
            "flavor": "Microsoft SQL Server",
            "database": self.database,
            "schema": self.schema,
            "tables": len(names),
            "table_names": names[:25],
        }

    def count(self, table: str) -> int:
        return int(self.scalar(f"SELECT COUNT(*) FROM {self._tref(table)}") or 0)

    def pk_min_max(self, table: str, column: str) -> tuple[Any, Any]:
        c = sb.quote(column, "mssql")
        rows = self.query_tuples(f"SELECT MIN({c}), MAX({c}) FROM {self._tref(table)}")
        return rows[0][0], rows[0][1]

    def fetch_chunk(
        self, table: str, columns: list[str], pk: list[str], after: Sequence[Any] | None = None,
        lower: Any = None, upper: Any = None, limit: int = 1000, binary_order: bool = False,
        string_pk: Sequence[bool] | None = None,
    ) -> list[tuple]:
        binary = [bool(binary_order and s) for s in (string_pk or [False] * len(pk))]
        sql, params = sb.build_range_select(
            table, columns, pk, named=False, after=after, lower=lower, upper=upper, limit=limit,
            binary=binary, dialect="mssql", placeholder="%s", table_ref=self._tref(table),
        )
        return self.query_tuples(sql, params.values)

    def fetch_by_keys(self, table: str, columns: list[str], pk: list[str], keys: list[Sequence[Any]]) -> list[tuple]:
        if not keys:
            return []
        sql = sb.build_key_lookup(
            table, columns, pk, len(keys), dialect="mssql", placeholder="%s", table_ref=self._tref(table)
        )
        return self.query_tuples(sql, [v for k in keys for v in k])

    def aggregates(self, table: str, specs: list[AggSpec]) -> dict[str, Any]:
        sql, keys = sb.build_aggregate_select(table, specs, dialect="mssql", table_ref=self._tref(table))
        return dict(zip(keys, self.query_tuples(sql)[0]))

    def group_counts(self, table: str, column: str) -> dict[Any, int]:
        sql = sb.build_group_counts(table, column, dialect="mssql", table_ref=self._tref(table))
        return {r[0]: int(r[1]) for r in self.query_tuples(sql)}

    def orphan_count(self, table: str, columns: list[str], ref_table: str, ref_columns: list[str]) -> int:
        sql = sb.build_orphan_key_count(
            table, columns, ref_table, ref_columns, dialect="mssql",
            table_ref=self._tref(table), ref_table_ref=self._tref(ref_table),
        )
        return int(self.scalar(sql) or 0)

    def sample_keys(self, table: str, pk: list[str], n: int, int_pk: bool) -> list[tuple]:
        cols = ", ".join(sb.quote(c, "mssql") for c in pk)
        t = self._tref(table)
        order_asc = ", ".join(sb.quote(c, "mssql") for c in pk)
        order_desc = ", ".join(f'{sb.quote(c, "mssql")} DESC' for c in pk)
        keys: list[tuple] = []
        keys += self.query_tuples(f"SELECT TOP 2 {cols} FROM {t} ORDER BY {order_asc}")
        keys += self.query_tuples(f"SELECT TOP 2 {cols} FROM {t} ORDER BY {order_desc}")
        remaining = max(0, n - len(keys))
        if remaining and int_pk:
            lo, hi = self.pk_min_max(table, pk[0])
            if lo is not None and hi is not None and hi > lo:
                rng = random.Random(42)
                c0 = sb.quote(pk[0], "mssql")
                for _ in range(remaining):
                    r = rng.randint(int(lo), int(hi))
                    keys += self.query_tuples(
                        f"SELECT TOP 1 {cols} FROM {t} WHERE {c0} >= %s ORDER BY {order_asc}", (r,)
                    )
        elif remaining:
            keys += self.query_tuples(f"SELECT TOP {int(remaining)} {cols} FROM {t} ORDER BY NEWID()")
        seen, unique = set(), []
        for k in keys:
            if k not in seen:
                seen.add(k)
                unique.append(tuple(k))
        return unique

    def binlog_position(self) -> dict[str, Any] | None:
        return None

    def server_variables(self, names: Sequence[str]) -> dict[str, str]:
        return {"version": str(self.scalar("SELECT @@VERSION") or "").splitlines()[0]}

    def is_read_only(self) -> bool:
        val = self.scalar("SELECT is_read_only FROM sys.databases WHERE name = %s", (self.database,))
        return bool(val)

    def set_read_only(self, enabled: bool) -> None:
        mode = "READ_ONLY" if enabled else "READ_WRITE"
        self.query_tuples(f'ALTER DATABASE {sb.quote(self.database, "mssql")} SET {mode} WITH ROLLBACK IMMEDIATE')
