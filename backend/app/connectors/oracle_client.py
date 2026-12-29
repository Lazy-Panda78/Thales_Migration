"""Oracle Database source adapter (uses python-oracledb thin mode when installed)."""
from __future__ import annotations

import random
import threading
from typing import Any, Sequence

from app.connectors import sql_builders as sb
from app.connectors.base import AggSpec


class OracleSource:
    engine = "oracle"

    def __init__(
        self,
        host: str,
        port: int = 1521,
        user: str = "system",
        password: str = "",
        database: str = "FREE",
        schema: str | None = None,
        connect_timeout: int = 10,
    ):
        self.host, self.port, self.user, self._password = host, int(port), user, password
        self.database = database or "FREE"  # Oracle service name / SID
        self.schema = (schema or user or "").upper()
        self.connect_timeout = int(connect_timeout)
        self._conn: Any = None
        self._lock = threading.Lock()

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> "OracleSource":
        return cls(
            host=cfg["host"],
            port=int(cfg.get("port") or 1521),
            user=cfg.get("user") or "system",
            password=cfg.get("password") or "",
            database=cfg.get("database") or "FREE",
            schema=cfg.get("schema_name") or cfg.get("schema") or cfg.get("user"),
            connect_timeout=int(cfg.get("connect_timeout", 10)),
        )

    def _connect(self) -> Any:
        try:
            import oracledb  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "Oracle driver 'oracledb' is not installed. Run `pip install oracledb` (or use Offline DDL Import with Oracle dialect)."
            ) from exc
        dsn = f"{self.host}:{self.port}/{self.database}"
        return oracledb.connect(user=self.user, password=self._password, dsn=dsn)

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

    def query(self, sql: str, params: Sequence[Any] | dict[str, Any] | None = None) -> list[dict[str, Any]]:
        with self._lock:
            cur = self.conn.cursor()
            try:
                cur.execute(sql, params or ())
                cols = [d[0] for d in (cur.description or [])]
                return [dict(zip(cols, r)) for r in cur.fetchall()]
            finally:
                cur.close()

    def query_tuples(self, sql: str, params: Sequence[Any] | dict[str, Any] | None = None) -> list[tuple]:
        with self._lock:
            cur = self.conn.cursor()
            try:
                cur.execute(sql, params or ())
                return list(cur.fetchall())
            finally:
                cur.close()

    def scalar(self, sql: str, params: Sequence[Any] | dict[str, Any] | None = None) -> Any:
        rows = self.query_tuples(sql, params)
        return rows[0][0] if rows else None

    def list_databases(self) -> list[str]:
        rows = self.query_tuples("SELECT username FROM all_users WHERE oracle_maintained = 'N' ORDER BY username")
        return [str(r[0]) for r in rows] or [self.database]

    def ping(self) -> dict[str, Any]:
        ver = str(self.scalar("SELECT banner FROM v$version WHERE ROWNUM = 1") or "Oracle Database")
        rows = self.query_tuples("SELECT table_name FROM user_tables ORDER BY table_name")
        names = [str(r[0]) for r in rows]
        return {
            "ok": True,
            "engine": "oracle",
            "version": ver,
            "flavor": "Oracle Database",
            "database": self.database,
            "schema": self.schema,
            "tables": len(names),
            "table_names": names[:25],
        }

    def count(self, table: str) -> int:
        return int(self.scalar(f'SELECT COUNT(*) FROM {sb.quote(table, "oracle")}') or 0)

    def pk_min_max(self, table: str, column: str) -> tuple[Any, Any]:
        c = sb.quote(column, "oracle")
        rows = self.query_tuples(f'SELECT MIN({c}), MAX({c}) FROM {sb.quote(table, "oracle")}')
        return rows[0][0], rows[0][1]

    def fetch_chunk(
        self, table: str, columns: list[str], pk: list[str], after: Sequence[Any] | None = None,
        lower: Any = None, upper: Any = None, limit: int = 1000, binary_order: bool = False,
        string_pk: Sequence[bool] | None = None,
    ) -> list[tuple]:
        sql, params = sb.build_range_select(
            table, columns, pk, named=False, after=after, lower=lower, upper=upper, limit=limit,
            dialect="oracle", placeholder=":p",
        )
        return self.query_tuples(sql, params.as_dict())

    def fetch_by_keys(self, table: str, columns: list[str], pk: list[str], keys: list[Sequence[Any]]) -> list[tuple]:
        if not keys:
            return []
        sql = sb.build_key_lookup(table, columns, pk, len(keys), dialect="oracle", placeholder=":p")
        flat = [v for k in keys for v in k]
        return self.query_tuples(sql, {f"p{i}": v for i, v in enumerate(flat)})

    def aggregates(self, table: str, specs: list[AggSpec]) -> dict[str, Any]:
        sql, keys = sb.build_aggregate_select(table, specs, dialect="oracle")
        return dict(zip(keys, self.query_tuples(sql)[0]))

    def group_counts(self, table: str, column: str) -> dict[Any, int]:
        return {r[0]: int(r[1]) for r in self.query_tuples(sb.build_group_counts(table, column, dialect="oracle"))}

    def orphan_count(self, table: str, columns: list[str], ref_table: str, ref_columns: list[str]) -> int:
        sql = sb.build_orphan_key_count(table, columns, ref_table, ref_columns, dialect="oracle")
        return int(self.scalar(sql) or 0)

    def sample_keys(self, table: str, pk: list[str], n: int, int_pk: bool) -> list[tuple]:
        cols = ", ".join(sb.quote(c, "oracle") for c in pk)
        t = sb.quote(table, "oracle")
        order_asc = ", ".join(sb.quote(c, "oracle") for c in pk)
        order_desc = ", ".join(f'{sb.quote(c, "oracle")} DESC' for c in pk)
        keys: list[tuple] = []
        keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY {order_asc} FETCH FIRST 2 ROWS ONLY")
        keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY {order_desc} FETCH FIRST 2 ROWS ONLY")
        remaining = max(0, n - len(keys))
        if remaining and int_pk:
            lo, hi = self.pk_min_max(table, pk[0])
            if lo is not None and hi is not None and hi > lo:
                rng = random.Random(42)
                c0 = sb.quote(pk[0], "oracle")
                for _ in range(remaining):
                    r = rng.randint(int(lo), int(hi))
                    keys += self.query_tuples(
                        f"SELECT {cols} FROM {t} WHERE {c0} >= :p0 ORDER BY {order_asc} FETCH FIRST 1 ROWS ONLY",
                        {"p0": r},
                    )
        seen, unique = set(), []
        for k in keys:
            if k not in seen:
                seen.add(k)
                unique.append(tuple(k))
        return unique

    def binlog_position(self) -> dict[str, Any] | None:
        return None

    def server_variables(self, names: Sequence[str]) -> dict[str, str]:
        return {"version": str(self.scalar("SELECT banner FROM v$version WHERE ROWNUM = 1") or "Oracle")}

    def is_read_only(self) -> bool:
        val = self.scalar("SELECT open_mode FROM v$database")
        return "READ ONLY" in str(val or "").upper()

    def set_read_only(self, enabled: bool) -> None:
        raise NotImplementedError("Toggle Oracle READ ONLY mode via DBA maintenance window.")
