"""PostgreSQL source adapter (psycopg3). Works with local Postgres, Neon, Supabase, RDS, Cloud SQL, Azure Postgres & CockroachDB."""
from __future__ import annotations

import random
import threading
from contextlib import contextmanager
from typing import Any, Iterator, Sequence

import psycopg
from psycopg.rows import dict_row

from app.connectors import sql_builders as sb
from app.connectors.base import AggSpec


class PostgresSource:
    engine = "postgresql"

    def __init__(
        self,
        host: str,
        port: int = 5432,
        user: str = "postgres",
        password: str = "",
        database: str = "postgres",
        schema: str = "public",
        ssl_ca: str | None = None,
        ssl_enabled: bool = False,
        connect_timeout: int = 10,
        read_timeout: int = 600,
    ):
        self.host, self.port, self.user, self._password = host, int(port), user, password
        self.database = database
        self.schema = (schema or "public").strip() or "public"
        self.ssl_ca = ssl_ca
        self.ssl_enabled = bool(ssl_enabled or ssl_ca)
        self.connect_timeout, self.read_timeout = int(connect_timeout), int(read_timeout)
        self._conn: psycopg.Connection | None = None
        self._lock = threading.Lock()

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> "PostgresSource":
        return cls(
            host=cfg["host"],
            port=int(cfg.get("port") or 5432),
            user=cfg.get("user") or "postgres",
            password=cfg.get("password") or "",
            database=cfg.get("database") or "postgres",
            schema=cfg.get("schema_name") or cfg.get("schema") or "public",
            ssl_ca=cfg.get("ssl_ca") or None,
            ssl_enabled=bool(cfg.get("ssl_enabled") or cfg.get("ssl_ca")),
            connect_timeout=int(cfg.get("connect_timeout", 10)),
            read_timeout=int(cfg.get("read_timeout", 600)),
        )

    def _tref(self, table: str) -> str:
        return f'{sb.quote(self.schema, "postgresql")}.{sb.quote(table, "postgresql")}'

    # ------------------------------------------------------------------ connection
    def _connect(self) -> psycopg.Connection:
        kwargs: dict[str, Any] = dict(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self._password,
            dbname=self.database or "postgres",
            connect_timeout=self.connect_timeout,
            autocommit=True,
            prepare_threshold=None,  # PgBouncer / Neon pooler safe
            options="-c timezone=UTC",
        )
        if self.ssl_ca:
            kwargs["sslmode"] = "verify-ca"
            kwargs["sslrootcert"] = self.ssl_ca
        elif self.ssl_enabled:
            kwargs["sslmode"] = "require"
        return psycopg.connect(**kwargs)

    @property
    def conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = self._connect()
        return self._conn

    @contextmanager
    def cursor(self, dict_rows: bool = False) -> Iterator[Any]:
        with self._lock:
            if self._conn is None or self._conn.closed:
                self._conn = self._connect()
            row_factory = dict_row if dict_rows else None
            with self.conn.cursor(row_factory=row_factory) as cur:
                yield cur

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
            cur.execute(sql, params or None)
            return list(cur.fetchall())

    def query_tuples(self, sql: str, params: Sequence[Any] | None = None) -> list[tuple]:
        with self.cursor() as cur:
            cur.execute(sql, params or None)
            return list(cur.fetchall())

    def scalar(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        rows = self.query_tuples(sql, params)
        return rows[0][0] if rows else None

    def list_databases(self) -> list[str]:
        rows = self.query_tuples(
            "SELECT datname FROM pg_database WHERE datistemplate = false AND datname NOT IN ('postgres') ORDER BY datname"
        )
        dbs = [str(r[0]) for r in rows]
        if not dbs:
            all_rows = self.query_tuples("SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname")
            dbs = [str(r[0]) for r in all_rows]
        return dbs

    def ping(self) -> dict[str, Any]:
        row = self.query("SELECT version() AS version, current_database() AS db, current_schema() AS sch")[0]
        table_rows = self.query_tuples(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = %s AND table_type = 'BASE TABLE' ORDER BY table_name",
            (self.schema,),
        )
        table_names = [str(r[0]) for r in table_rows]
        ver = str(row["version"])
        short_ver = ver.split(",")[0]
        return {
            "ok": True,
            "engine": "postgresql",
            "version": short_ver,
            "flavor": "PostgreSQL",
            "database": row["db"] or self.database,
            "schema": self.schema,
            "tables": len(table_names),
            "table_names": table_names[:25],
        }

    # ------------------------------------------------------------------ data access
    def count(self, table: str) -> int:
        return int(self.scalar(f"SELECT COUNT(*) FROM {self._tref(table)}") or 0)

    def pk_min_max(self, table: str, column: str) -> tuple[Any, Any]:
        c = sb.quote(column, "postgresql")
        rows = self.query_tuples(f"SELECT MIN({c}), MAX({c}) FROM {self._tref(table)}")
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
            dialect="postgresql",
            placeholder="%s",
            table_ref=self._tref(table),
        )
        return self.query_tuples(sql, params.values)

    def fetch_by_keys(self, table: str, columns: list[str], pk: list[str], keys: list[Sequence[Any]]) -> list[tuple]:
        if not keys:
            return []
        sql = sb.build_key_lookup(
            table, columns, pk, len(keys), dialect="postgresql", placeholder="%s", table_ref=self._tref(table)
        )
        flat = [v for k in keys for v in k]
        return self.query_tuples(sql, flat)

    def aggregates(self, table: str, specs: list[AggSpec]) -> dict[str, Any]:
        sql, keys = sb.build_aggregate_select(table, specs, dialect="postgresql", table_ref=self._tref(table))
        row = self.query_tuples(sql)[0]
        return dict(zip(keys, row))

    def group_counts(self, table: str, column: str) -> dict[Any, int]:
        sql = sb.build_group_counts(table, column, dialect="postgresql", table_ref=self._tref(table))
        return {r[0]: int(r[1]) for r in self.query_tuples(sql)}

    def orphan_count(self, table: str, columns: list[str], ref_table: str, ref_columns: list[str]) -> int:
        sql = sb.build_orphan_key_count(
            table,
            columns,
            ref_table,
            ref_columns,
            dialect="postgresql",
            table_ref=self._tref(table),
            ref_table_ref=self._tref(ref_table),
        )
        return int(self.scalar(sql) or 0)

    def sample_keys(self, table: str, pk: list[str], n: int, int_pk: bool) -> list[tuple]:
        cols = ", ".join(sb.quote(c, "postgresql") for c in pk)
        t = self._tref(table)
        order_asc = ", ".join(sb.quote(c, "postgresql") for c in pk)
        order_desc = ", ".join(f'{sb.quote(c, "postgresql")} DESC' for c in pk)
        keys: list[tuple] = []
        keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY {order_asc} LIMIT 2")
        keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY {order_desc} LIMIT 2")
        remaining = max(0, n - len(keys))
        if remaining and int_pk:
            lo, hi = self.pk_min_max(table, pk[0])
            if lo is not None and hi is not None and hi > lo:
                rng = random.Random(42)
                c0 = sb.quote(pk[0], "postgresql")
                for _ in range(remaining):
                    r = rng.randint(int(lo), int(hi))
                    keys += self.query_tuples(
                        f"SELECT {cols} FROM {t} WHERE {c0} >= %s ORDER BY {order_asc} LIMIT 1", (r,)
                    )
        elif remaining:
            keys += self.query_tuples(f"SELECT {cols} FROM {t} ORDER BY RANDOM() LIMIT %s", (remaining,))
        seen, unique = set(), []
        for k in keys:
            if k not in seen:
                seen.add(k)
                unique.append(tuple(k))
        return unique

    # ------------------------------------------------------------------ WAL / CDC readiness / cutover
    def binlog_position(self) -> dict[str, Any] | None:
        try:
            lsn = self.scalar("SELECT pg_current_wal_lsn()::text")
            if lsn:
                return {"file": "wal", "position": str(lsn), "gtid_set": None}
        except Exception:  # noqa: BLE001
            pass
        return None

    def server_variables(self, names: Sequence[str]) -> dict[str, str]:
        if not names:
            return {}
        placeholders = ", ".join(["%s"] * len(names))
        rows = self.query_tuples(
            f"SELECT name, setting FROM pg_settings WHERE name IN ({placeholders})", list(names)
        )
        return {str(r[0]): str(r[1]) for r in rows}

    def is_read_only(self) -> bool:
        val = self.scalar("SHOW default_transaction_read_only")
        return str(val).lower() in ("on", "true", "1")

    def set_read_only(self, enabled: bool) -> None:
        val = "on" if enabled else "off"
        db = sb.quote(self.database, "postgresql")
        self.query_tuples(f"ALTER DATABASE {db} SET default_transaction_read_only = {val}")
