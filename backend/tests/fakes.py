"""In-memory SourceAdapter (MySQL) and TargetAdapter (Spanner) fakes for deterministic end-to-end tests."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Sequence

from app.connectors.base import ROW_COUNT_KEY, AggSpec, Mutation, RowVersion, VersionedMutation
from app.connectors.errors import TransientError


def _cmp_tuple(a: Sequence[Any], b: Sequence[Any]) -> int:
    for x, y in zip(a, b):
        if x < y:
            return -1
        if x > y:
            return 1
    return 0


def _compute_aggregates(rows: list[dict[str, Any]], specs: list[AggSpec]) -> dict[str, Any]:
    out: dict[str, Any] = {ROW_COUNT_KEY: len(rows)}
    for s in specs:
        vals = [r.get(s.column) for r in rows if r.get(s.column) is not None]
        if s.kind == "count":
            out[s.key] = len(vals)
        elif s.kind == "sum":
            out[s.key] = sum(vals, Decimal("0") if any(isinstance(v, Decimal) for v in vals) else 0) if vals else None
        elif s.kind == "min":
            out[s.key] = min(vals) if vals else None
        elif s.kind == "max":
            out[s.key] = max(vals) if vals else None
        elif s.kind == "sum_len":
            out[s.key] = sum(len(str(v)) for v in vals) if vals else None
        elif s.kind == "sum_bytes":
            out[s.key] = sum(len(v) if isinstance(v, (bytes, bytearray)) else len(str(v).encode()) for v in vals) if vals else None
    return out


class FakeSource:
    """In-memory MySQL source seeded with the 4 project tables: features, customers, products, orders."""

    def __init__(self, database: str = "thales"):
        self.database = database
        self.read_only = False
        self.binlog = {"file": "mysql-bin.000010", "position": 102400, "gtid_set": "uuid-1:1-500"}
        self.tables_data: dict[str, list[dict[str, Any]]] = {
            "features": [
                {"feature_id": 1, "code": "F01", "name": "Cloud Encryption", "enabled": 1, "created_at": datetime(2026, 1, 1, 10, 0, 0)},
                {"feature_id": 2, "code": "F02", "name": "HSM Key Vault", "enabled": 1, "created_at": datetime(2026, 1, 2, 10, 0, 0)},
            ],
            "customers": [
                {"customer_id": i, "email": f"user{i}@thales.test", "full_name": f"User {i}", "tier": ("enterprise" if i % 2 == 0 else "standard"), "credit_limit": Decimal(f"{1000 * i}.50")}
                for i in range(1, 26)
            ],
            "products": [
                {"product_id": 10, "sku": "SKU-10", "name": "CipherTrust", "feature_id": 1, "unit_price": Decimal("1499.50")},
                {"product_id": 20, "sku": "SKU-20", "name": "Luna HSM", "feature_id": 2, "unit_price": Decimal("4999.00")},
            ],
            "orders": [
                {
                    "order_id": i,
                    "customer_id": ((i - 1) % 25) + 1,
                    "product_id": 10 if i % 2 == 0 else 20,
                    "quantity": (i % 5) + 1,
                    "total_amount": Decimal("1499.50") * ((i % 5) + 1),
                    "status": ["pending", "paid", "shipped", "cancelled"][i % 4],
                    "ordered_at": datetime(2026, 2, (i % 28) + 1, 12, 0, 0),
                }
                for i in range(1, 61)
            ],
        }

    def ping(self) -> dict[str, Any]:
        return {
            "ok": True, "version": "8.0.36-fake", "flavor": "FakeMySQL",
            "database": self.database, "tables": len(self.tables_data), "table_names": sorted(self.tables_data.keys()),
        }

    def list_databases(self) -> list[str]:
        return [self.database, "b2b_software_migration"]

    def close(self) -> None:
        return None

    def server_variables(self, _names: Sequence[str]) -> dict[str, str]:
        return {
            "version": "8.0.36", "version_comment": "MySQL Community", "character_set_server": "utf8mb4",
            "time_zone": "+00:00", "log_bin": "ON", "binlog_format": "ROW", "binlog_row_image": "FULL",
            "binlog_expire_logs_seconds": "604800", "gtid_mode": "ON",
        }

    def query(self, sql: str, _params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        s = sql.upper()
        if "INFORMATION_SCHEMA.TABLES" in s:
            return [
                {"TABLE_NAME": t, "ENGINE": "InnoDB", "TABLE_ROWS": len(rows), "DATA_LENGTH": 4096, "INDEX_LENGTH": 2048, "AUTO_INCREMENT": len(rows) + 1, "TABLE_COLLATION": "utf8mb4_0900_ai_ci", "TABLE_COMMENT": ""}
                for t, rows in self.tables_data.items()
            ]
        if "INFORMATION_SCHEMA.COLUMNS" in s:
            return self._meta_columns()
        if "INFORMATION_SCHEMA.STATISTICS" in s:
            return self._meta_indexes()
        if "INFORMATION_SCHEMA.KEY_COLUMN_USAGE" in s:
            return self._meta_fks()
        return []

    def _meta_columns(self) -> list[dict[str, Any]]:
        specs = [
            ("features", [
                ("feature_id", "bigint", "bigint", "NO", None, None, None, None, "auto_increment"),
                ("code", "varchar", "varchar(64)", "NO", None, 64, None, None, ""),
                ("name", "varchar", "varchar(150)", "NO", None, 150, None, None, ""),
                ("enabled", "tinyint", "tinyint(1)", "NO", "1", None, 3, 0, ""),
                ("created_at", "datetime", "datetime", "NO", "CURRENT_TIMESTAMP", None, None, None, ""),
            ]),
            ("customers", [
                ("customer_id", "bigint", "bigint", "NO", None, None, None, None, "auto_increment"),
                ("email", "varchar", "varchar(255)", "NO", None, 255, None, None, ""),
                ("full_name", "varchar", "varchar(200)", "NO", None, 200, None, None, ""),
                ("tier", "enum", "enum('standard','gold','enterprise')", "NO", "standard", 10, None, None, ""),
                ("credit_limit", "decimal", "decimal(12,2)", "NO", "0.00", None, 12, 2, ""),
            ]),
            ("products", [
                ("product_id", "bigint", "bigint", "NO", None, None, None, None, "auto_increment"),
                ("sku", "varchar", "varchar(64)", "NO", None, 64, None, None, ""),
                ("name", "varchar", "varchar(200)", "NO", None, 200, None, None, ""),
                ("feature_id", "bigint", "bigint", "YES", None, None, None, None, ""),
                ("unit_price", "decimal", "decimal(10,2)", "NO", None, None, 10, 2, ""),
            ]),
            ("orders", [
                ("order_id", "bigint", "bigint", "NO", None, None, None, None, "auto_increment"),
                ("customer_id", "bigint", "bigint", "NO", None, None, None, None, ""),
                ("product_id", "bigint", "bigint", "NO", None, None, None, None, ""),
                ("quantity", "int", "int", "NO", None, None, None, None, ""),
                ("total_amount", "decimal", "decimal(12,2)", "NO", None, None, 12, 2, ""),
                ("status", "enum", "enum('pending','paid','shipped','cancelled')", "NO", "pending", 9, None, None, ""),
                ("ordered_at", "datetime", "datetime", "NO", "CURRENT_TIMESTAMP", None, None, None, ""),
            ]),
        ]
        out = []
        for t, cols in specs:
            for idx, (name, dt, ct, nul, dflt, clen, nprec, nscale, extra) in enumerate(cols, 1):
                out.append({
                    "TABLE_NAME": t, "COLUMN_NAME": name, "ORDINAL_POSITION": idx, "DATA_TYPE": dt, "COLUMN_TYPE": ct,
                    "IS_NULLABLE": nul, "COLUMN_DEFAULT": dflt, "CHARACTER_MAXIMUM_LENGTH": clen,
                    "NUMERIC_PRECISION": nprec, "NUMERIC_SCALE": nscale, "DATETIME_PRECISION": None,
                    "EXTRA": extra, "GENERATION_EXPRESSION": "", "CHARACTER_SET_NAME": "utf8mb4" if dt in ("varchar", "enum") else None,
                    "COLLATION_NAME": "utf8mb4_0900_ai_ci" if dt in ("varchar", "enum") else None, "COLUMN_COMMENT": "",
                })
        return out

    def _meta_indexes(self) -> list[dict[str, Any]]:
        rows = [
            ("features", "PRIMARY", 0, 1, "feature_id"),
            ("features", "uq_features_code", 0, 1, "code"),
            ("customers", "PRIMARY", 0, 1, "customer_id"),
            ("customers", "uq_customers_email", 0, 1, "email"),
            ("products", "PRIMARY", 0, 1, "product_id"),
            ("products", "idx_products_sku", 0, 1, "sku"),
            ("orders", "PRIMARY", 0, 1, "order_id"),
            ("orders", "idx_orders_customer", 1, 1, "customer_id"),
        ]
        return [
            {"TABLE_NAME": t, "INDEX_NAME": idx, "NON_UNIQUE": nu, "SEQ_IN_INDEX": seq, "COLUMN_NAME": col, "COLLATION": "A", "SUB_PART": None, "INDEX_TYPE": "BTREE", "EXPRESSION": None}
            for t, idx, nu, seq, col in rows
        ]

    def _meta_fks(self) -> list[dict[str, Any]]:
        return [
            {"TABLE_NAME": "products", "CONSTRAINT_NAME": "fk_products_feature", "COLUMN_NAME": "feature_id", "REFERENCED_TABLE_NAME": "features", "REFERENCED_COLUMN_NAME": "feature_id", "ORDINAL_POSITION": 1, "DELETE_RULE": "NO ACTION", "UPDATE_RULE": "NO ACTION"},
            {"TABLE_NAME": "orders", "CONSTRAINT_NAME": "fk_orders_customer", "COLUMN_NAME": "customer_id", "REFERENCED_TABLE_NAME": "customers", "REFERENCED_COLUMN_NAME": "customer_id", "ORDINAL_POSITION": 1, "DELETE_RULE": "NO ACTION", "UPDATE_RULE": "NO ACTION"},
            {"TABLE_NAME": "orders", "CONSTRAINT_NAME": "fk_orders_product", "COLUMN_NAME": "product_id", "REFERENCED_TABLE_NAME": "products", "REFERENCED_COLUMN_NAME": "product_id", "ORDINAL_POSITION": 1, "DELETE_RULE": "NO ACTION", "UPDATE_RULE": "NO ACTION"},
        ]

    def count(self, table: str) -> int:
        return len(self.tables_data[table])

    def pk_min_max(self, table: str, column: str) -> tuple[Any, Any]:
        vals = [r[column] for r in self.tables_data[table]]
        return (min(vals), max(vals)) if vals else (None, None)

    def fetch_chunk(
        self, table: str, columns: list[str], pk: list[str], after: Sequence[Any] | None = None,
        lower: Any = None, upper: Any = None, limit: int = 1000, **_kw,
    ) -> list[tuple]:
        rows = sorted(self.tables_data[table], key=lambda r: tuple(r[c] for c in pk))
        out = []
        for r in rows:
            k = [r[c] for c in pk]
            if lower is not None and k[0] < lower:
                continue
            if upper is not None and k[0] > upper:
                continue
            if after is not None and _cmp_tuple(k, after) <= 0:
                continue
            out.append(tuple(r[c] for c in columns))
            if len(out) >= limit:
                break
        return out

    def fetch_by_keys(self, table: str, columns: list[str], pk: list[str], keys: list[Sequence[Any]]) -> list[tuple]:
        key_set = {tuple(k) for k in keys}
        return [tuple(r[c] for c in columns) for r in self.tables_data[table] if tuple(r[c] for c in pk) in key_set]

    def aggregates(self, table: str, specs: list[AggSpec]) -> dict[str, Any]:
        return _compute_aggregates(self.tables_data[table], specs)

    def group_counts(self, table: str, column: str) -> dict[Any, int]:
        counts: dict[Any, int] = {}
        for r in self.tables_data[table]:
            v = r.get(column)
            counts[v] = counts.get(v, 0) + 1
        return counts

    def orphan_count(self, table: str, columns: list[str], ref_table: str, ref_columns: list[str]) -> int:
        parents = {tuple(r[c] for c in ref_columns) for r in self.tables_data[ref_table]}
        return sum(1 for r in self.tables_data[table] if all(r[c] is not None for c in columns) and tuple(r[c] for c in columns) not in parents)

    def sample_keys(self, table: str, pk: list[str], n: int, int_pk: bool) -> list[tuple]:
        rows = sorted(self.tables_data[table], key=lambda r: tuple(r[c] for c in pk))
        if not rows:
            return []
        picked = rows[:2] + rows[-2:] + rows[:: max(1, len(rows) // max(1, n))]
        seen, out = set(), []
        for r in picked:
            k = tuple(r[c] for c in pk)
            if k not in seen:
                seen.add(k)
                out.append(k)
        return out[:n]

    def binlog_position(self) -> dict[str, Any] | None:
        return dict(self.binlog)

    def is_read_only(self) -> bool:
        return self.read_only

    def set_read_only(self, enabled: bool) -> None:
        self.read_only = enabled


class FakeTarget:
    """In-memory Cloud Spanner target storing deployed schema + rows keyed by PK."""

    def __init__(self):
        self.tables: dict[str, dict[tuple, dict[str, Any]]] = {}
        self.columns: dict[str, dict[str, dict[str, Any]]] = {}
        self.pks: dict[str, list[str]] = {}
        self.indexes: dict[str, str] = {}
        self.ddl_statements: list[str] = []
        self.transient_failures_remaining: int = 0
        self.commits: int = 0
        self.commit_hook: Any = None
        self.versions: dict[tuple[str, str], RowVersion] = {}

    def ping(self) -> dict[str, Any]:
        return {"ok": True, "instance": "test-spanner-instance", "database": "thales", "tables": len(self.tables)}

    def close(self) -> None:
        return None

    def list_tables(self) -> set[str]:
        return set(self.tables.keys())

    def list_columns(self) -> dict[str, dict[str, dict[str, Any]]]:
        return self.columns

    def list_indexes(self) -> dict[str, str]:
        return dict(self.indexes)

    def list_constraints(self) -> set[str]:
        return set()

    def primary_keys(self) -> dict[str, list[str]]:
        return dict(self.pks)

    def get_ddl(self) -> list[str]:
        return list(self.ddl_statements)

    def apply_ddl(self, statements: list[str], timeout: int = 1200) -> None:
        import re
        for sql in statements:
            self.ddl_statements.append(sql)
            m_tbl = re.match(r"CREATE\s+TABLE\s+`?(\w+)`?\s*\((.*)\)\s*PRIMARY\s+KEY\s*\(([^)]+)\)", sql, re.S | re.I)
            if m_tbl:
                tname = m_tbl.group(1)
                body = m_tbl.group(2)
                pk_cols = [c.strip().strip("`") for c in m_tbl.group(3).split(",")]
                self.tables.setdefault(tname, {})
                self.pks[tname] = pk_cols
                col_map: dict[str, dict[str, Any]] = {}
                ordinal = 0
                for line in body.splitlines():
                    line = line.strip().rstrip(",")
                    if not line or line.upper().startswith("CONSTRAINT "):
                        continue
                    m_col = re.match(r"`?(\w+)`?\s+([A-Z0-9_]+(?:\([^)]+\))?)", line)
                    if m_col:
                        ordinal += 1
                        col_map[m_col.group(1)] = {"type": m_col.group(2), "nullable": "NOT NULL" not in line.upper(), "ordinal": ordinal}
                self.columns[tname] = col_map
                continue
            m_idx = re.match(r"CREATE\s+(?:UNIQUE\s+)?(?:NULL_FILTERED\s+)?INDEX\s+`?(\w+)`?\s+ON\s+`?(\w+)`?", sql, re.I)
            if m_idx:
                self.indexes[m_idx.group(1)] = m_idx.group(2)

    def write_rows(self, table: str, columns: list[str], rows: list[Sequence[Any]]) -> None:
        if self.transient_failures_remaining > 0:
            self.transient_failures_remaining -= 1
            raise TransientError("Simulated transient Spanner ABORTED error")
        pk = self.pks[table]
        store = self.tables[table]
        for row in rows:
            rec = dict(zip(columns, row))
            key = tuple(rec[c] for c in pk)
            store[key] = rec

    def delete_keys(self, table: str, keys: list[Sequence[Any]]) -> None:
        if self.transient_failures_remaining > 0:
            self.transient_failures_remaining -= 1
            raise TransientError("Simulated transient Spanner ABORTED error")
        store = self.tables[table]
        for key in keys:
            store.pop(tuple(key), None)

    def replace_row(self, table: str, columns: list[str], old_key: Sequence[Any], new_row: Sequence[Any]) -> None:
        if self.transient_failures_remaining > 0:
            self.transient_failures_remaining -= 1
            raise TransientError("Simulated transient Spanner ABORTED error")
        pk = self.pks[table]
        store = self.tables[table]
        store.pop(tuple(old_key), None)
        rec = dict(zip(columns, new_row))
        store[tuple(rec[c] for c in pk)] = rec

    def apply_mutations(self, mutations: Sequence[Mutation]) -> None:
        """Atomic, ordered commit. ``commit_hook`` lets tests fail or observe a commit before it takes effect."""
        if self.transient_failures_remaining > 0:
            self.transient_failures_remaining -= 1
            raise TransientError("Simulated transient Spanner ABORTED error")
        if self.commit_hook is not None:
            self.commit_hook(list(mutations))
        self.commits += 1
        for m in mutations:
            store = self.tables[m.table]
            if m.kind == "delete":
                store.pop(tuple(m.values), None)
            else:
                rec = dict(zip(m.columns, m.values))
                store[tuple(rec[c] for c in self.pks[m.table])] = rec

    def ensure_version_table(self) -> None:
        return None

    def apply_versioned(self, scope: str, changes: Sequence[VersionedMutation]) -> list[str]:
        from app.agents.cdc_versioned_apply import decide

        decisions = [decide(self.versions.get((scope, c.key_hash)), c.version) for c in changes]
        newer = [c for c, d in zip(changes, decisions) if d == "apply"]
        self.apply_mutations([c.mutation for c in newer])
        self.versions.update({(scope, c.key_hash): c.version for c in newer})
        return decisions

    def count(self, table: str) -> int:
        return len(self.tables.get(table, {}))

    def fetch_range(
        self, table: str, columns: list[str], pk: list[str], pk_types: list[str],
        after: Sequence[Any] | None = None, until: Sequence[Any] | None = None,
        lower: Any = None, upper: Any = None, limit: int | None = None,
    ) -> list[tuple]:
        recs = sorted(self.tables[table].values(), key=lambda r: tuple(r[c] for c in pk))
        out: list[tuple] = []
        for r in recs:
            if limit is not None and len(out) == limit:
                break
            k = [r[c] for c in pk]
            if lower is not None and k[0] < lower:
                continue
            if upper is not None and k[0] > upper:
                continue
            if after is not None and _cmp_tuple(k, after) <= 0:
                continue
            if until is not None and _cmp_tuple(k, until) > 0:
                continue
            out.append(tuple(r.get(c) for c in columns))
        return out

    def read_keys(self, table: str, columns: list[str], keys: list[Sequence[Any]]) -> list[tuple]:
        store = self.tables[table]
        out = []
        for k in keys:
            rec = store.get(tuple(k))
            if rec is not None:
                out.append(tuple(rec.get(c) for c in columns))
        return out

    def aggregates(self, table: str, specs: list[AggSpec], column_types: dict[str, str]) -> dict[str, Any]:
        return _compute_aggregates(list(self.tables[table].values()), specs)

    def group_counts(self, table: str, column: str) -> dict[Any, int]:
        counts: dict[Any, int] = {}
        for r in self.tables[table].values():
            v = r.get(column)
            counts[v] = counts.get(v, 0) + 1
        return counts

    def orphan_count(self, table: str, columns: list[str], ref_table: str, ref_columns: list[str]) -> int:
        parents = {tuple(r[c] for c in ref_columns) for r in self.tables[ref_table].values()}
        return sum(
            1 for r in self.tables[table].values()
            if all(r.get(c) is not None for c in columns) and tuple(r[c] for c in columns) not in parents
        )
