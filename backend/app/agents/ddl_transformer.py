"""DDL Transformation Agent: turns a SchemaInventory into GoogleSQL Cloud Spanner DDL + column mapping metadata."""
from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from typing import Any

import sqlglot

from app.agents.compatibility import GOOGLESQL_RESERVED
from app.agents.type_mapper import map_column
from app.schemas.inventory import (
    Column,
    ForeignKey,
    Index,
    SchemaInventory,
    Table,
    topological_table_order,
)


def quote_ident(name: str, always: bool = False) -> str:
    if always or name.upper() in GOOGLESQL_RESERVED or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
        return "`" + name.replace("`", "``") + "`"
    return name


def _sql_literal(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _translate_default(col: Column, base_type: str) -> str | None:
    if col.default is None or col.generation_expression:
        return None
    raw = col.default.strip()
    upper = raw.upper()
    if upper == "NULL":
        return None
    if upper in ("CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP()", "NOW()"):
        return "CURRENT_TIMESTAMP()" if base_type == "TIMESTAMP" else None
    if col.default_is_expression:
        return None
    if base_type == "INT64":
        try:
            return str(int(raw))
        except ValueError:
            return None
    if base_type == "FLOAT64":
        try:
            return str(float(raw))
        except ValueError:
            return None
    if base_type == "NUMERIC":
        return f"NUMERIC {_sql_literal(raw)}"
    if base_type == "BOOL":
        if upper in ("1", "TRUE", "B'1'"):
            return "TRUE"
        if upper in ("0", "FALSE", "B'0'"):
            return "FALSE"
        return None
    if base_type == "STRING":
        return _sql_literal(raw)
    if base_type == "DATE":
        if raw.startswith("0000-00-00"):
            return None
        return f"DATE {_sql_literal(raw)}"
    if base_type == "TIMESTAMP":
        if raw.startswith("0000-00-00"):
            return None
        return f"TIMESTAMP {_sql_literal(raw + 'Z' if 'T' in raw else raw.replace(' ', 'T') + 'Z')}"
    return None


def _transpile_expr(mysql_expr: str) -> str | None:
    try:
        # BigQuery dialect is GoogleSQL-compatible for scalar expressions
        return sqlglot.transpile(mysql_expr, read="mysql", write="bigquery")[0]
    except Exception:  # noqa: BLE001
        return None


class DDLTransformerAgent:
    """Generates Cloud Spanner GoogleSQL DDL and the exact column mapping table used by bulk load & validation."""

    def transform(
        self,
        inventory: SchemaInventory,
        options: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        opts = options or {}
        allow_synthetic_pk = bool(opts.get("synthetic_pk_for_keyless", False))
        emit_fks = bool(opts.get("emit_foreign_keys", True))
        emit_indexes = bool(opts.get("emit_indexes", True))
        emit_checks = bool(opts.get("emit_checks", True))

        levels = topological_table_order(inventory)
        ordered_tables = [t for lvl in levels for t in lvl]

        # Detect duplicate index names across tables (Spanner index namespace is database-global)
        idx_name_counts: dict[str, int] = {}
        for t in inventory.tables:
            for idx in t.indexes:
                idx_name_counts[idx.name.lower()] = idx_name_counts.get(idx.name.lower(), 0) + 1

        table_statements: list[dict[str, Any]] = []
        index_statements: list[dict[str, Any]] = []
        warnings: list[str] = []
        skipped: list[dict[str, Any]] = []
        table_mappings: dict[str, dict[str, Any]] = {}

        for tname in ordered_tables:
            table = inventory.table(tname)
            if table is None:
                continue

            col_defs: list[str] = []
            col_meta: list[dict[str, Any]] = []
            table_constraints: list[str] = []
            pk_cols = list(table.primary_key)
            synthetic_pk = False

            if not pk_cols:
                if allow_synthetic_pk:
                    synthetic_pk = True
                    pk_cols = ["_migration_row_id"]
                    col_defs.append("  `_migration_row_id` STRING(36) NOT NULL")
                    warnings.append(f"Table '{table.name}' had no PRIMARY KEY; added synthetic '_migration_row_id'.")
                else:
                    skipped.append({"object": table.name, "kind": "table", "reason": "No PRIMARY KEY defined"})
                    warnings.append(f"Skipped table '{table.name}': no PRIMARY KEY (enable synthetic_pk_for_keyless to generate one).")
                    continue

            for col in table.columns:
                mapped = map_column(col, opts)
                if mapped.ddl is None or mapped.base is None:
                    skipped.append(
                        {"object": f"{table.name}.{col.name}", "kind": "column", "reason": f"Unsupported type {col.column_type}"}
                    )
                    warnings.append(f"Skipped unsupported column {table.name}.{col.name} ({col.column_type}).")
                    continue

                parts = [f"  {quote_ident(col.name)}", mapped.ddl]
                if col.generation_expression:
                    transpiled = _transpile_expr(col.generation_expression)
                    if transpiled:
                        parts.append(f"AS ({transpiled}) STORED")
                    else:
                        warnings.append(f"Could not transpile generated expression on {table.name}.{col.name}; emitting regular column.")
                else:
                    if not col.nullable or col.name in pk_cols:
                        parts.append("NOT NULL")
                    default_sql = _translate_default(col, mapped.base)
                    if default_sql is not None:
                        parts.append(f"DEFAULT ({default_sql})")

                col_defs.append(" ".join(parts))

                # ENUM -> CHECK constraint
                if emit_checks and col.data_type == "enum":
                    vals = col.enum_values()
                    if vals:
                        cname = f"chk_{table.name}_{col.name}_enum"
                        allowed = ", ".join(_sql_literal(v) for v in vals)
                        table_constraints.append(
                            f"  CONSTRAINT {quote_ident(cname)} CHECK ({quote_ident(col.name)} IN ({allowed}))"
                        )

                col_meta.append(
                    {
                        "name": col.name,
                        "source_type": col.column_type,
                        "data_type": col.data_type,
                        "target_type": mapped.ddl,
                        "target_base": mapped.base,
                        "conversion": mapped.conversion,
                        "nullable": col.nullable and col.name not in pk_cols,
                        "is_pk": col.name in pk_cols,
                        "is_generated": bool(col.generation_expression),
                        "is_auto_increment": col.is_auto_increment,
                    }
                )

            # Check constraints
            if emit_checks:
                for chk in table.checks:
                    expr_sql = _transpile_expr(chk.clause)
                    if expr_sql:
                        cname = f"{table.name}_{chk.name}" if len(table.name) + len(chk.name) < 120 else chk.name
                        table_constraints.append(f"  CONSTRAINT {quote_ident(cname)} CHECK ({expr_sql})")
                    else:
                        skipped.append({"object": f"{table.name}.{chk.name}", "kind": "check", "reason": "Could not transpile clause"})

            # Foreign keys
            if emit_fks:
                for fk in table.foreign_keys:
                    fk_sql = self._format_fk(table, fk, warnings)
                    if fk_sql:
                        table_constraints.append(fk_sql)

            body_lines = col_defs + table_constraints
            pk_sql = ", ".join(quote_ident(c) for c in pk_cols)
            ddl = f"CREATE TABLE {quote_ident(table.name)} (\n" + ",\n".join(body_lines) + f"\n) PRIMARY KEY ({pk_sql})"

            table_statements.append({"kind": "table", "name": table.name, "table": table.name, "sql": ddl})

            # Secondary indexes
            if emit_indexes:
                for idx in table.indexes:
                    res = self._format_index(table, idx, idx_name_counts, skipped, warnings)
                    if res is not None:
                        index_statements.append(res)

            table_mappings[table.name] = {
                "table": table.name,
                "primary_key": pk_cols,
                "synthetic_pk": synthetic_pk,
                "columns": col_meta,
                "foreign_keys": [fk.model_dump() for fk in table.foreign_keys],
            }

        all_statements = table_statements + index_statements
        full_sql = ";\n\n".join(s["sql"] for s in all_statements) + (";\n" if all_statements else "")
        checksum = hashlib.sha256(full_sql.encode("utf-8")).hexdigest()

        return {
            "database": inventory.database,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "inventory_checksum": inventory.structural_checksum(),
            "checksum": checksum,
            "load_order": ordered_tables,
            "load_levels": levels,
            "statements": all_statements,
            "full_sql": full_sql,
            "table_mappings": table_mappings,
            "warnings": warnings,
            "skipped": skipped,
            "summary": {
                "tables": len(table_statements),
                "indexes": len(index_statements),
                "statements_total": len(all_statements),
                "warnings": len(warnings),
                "skipped": len(skipped),
            },
        }

    def _format_fk(self, table: Table, fk: ForeignKey, warnings: list[str]) -> str | None:
        cols = ", ".join(quote_ident(c) for c in fk.columns)
        ref_cols = ", ".join(quote_ident(c) for c in fk.ref_columns)
        action = ""
        if fk.on_delete == "CASCADE":
            action = " ON DELETE CASCADE"
        elif fk.on_delete not in ("NO ACTION", "RESTRICT"):
            warnings.append(f"FK {table.name}.{fk.name}: ON DELETE {fk.on_delete} emitted as NO ACTION.")
        cname = fk.name
        return f"  CONSTRAINT {quote_ident(cname)} FOREIGN KEY ({cols}) REFERENCES {quote_ident(fk.ref_table)} ({ref_cols}){action}"

    def _format_index(
        self,
        table: Table,
        idx: Index,
        idx_name_counts: dict[str, int],
        skipped: list[dict[str, Any]],
        warnings: list[str],
    ) -> dict[str, Any] | None:
        if idx.index_type in ("FULLTEXT", "SPATIAL"):
            skipped.append({"object": f"{table.name}.{idx.name}", "kind": "index", "reason": f"{idx.index_type} unsupported"})
            return None
        if any(c.expression and not c.name for c in idx.columns):
            skipped.append({"object": f"{table.name}.{idx.name}", "kind": "index", "reason": "Functional index unsupported"})
            return None

        col_names = [c.name for c in idx.columns if c.name]
        if not col_names:
            return None

        # Skip redundant index matching PK prefix when non-unique
        if not idx.unique and col_names == table.primary_key[: len(col_names)]:
            skipped.append({"object": f"{table.name}.{idx.name}", "kind": "index", "reason": "Redundant with PRIMARY KEY"})
            return None

        global_name = idx.name
        if idx_name_counts.get(idx.name.lower(), 0) > 1 or idx.name.lower() == table.name.lower():
            global_name = f"{table.name}_{idx.name}"

        unique_sql = "UNIQUE " if idx.unique else ""
        null_filtered = ""
        if idx.unique:
            has_nullable = any((table.column(c).nullable if table.column(c) else False) for c in col_names)
            if has_nullable:
                null_filtered = "NULL_FILTERED "

        cols_sql = ", ".join(
            f"{quote_ident(c.name)}{' DESC' if c.descending else ''}" for c in idx.columns if c.name
        )
        sql = f"CREATE {unique_sql}{null_filtered}INDEX {quote_ident(global_name)} ON {quote_ident(table.name)} ({cols_sql})"
        return {"kind": "index", "name": global_name, "table": table.name, "sql": sql}
