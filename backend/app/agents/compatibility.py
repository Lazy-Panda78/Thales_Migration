"""Compatibility Assessment Agent: evaluates rules/compatibility_rules.yaml deterministically."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.agents.type_mapper import map_column
from app.config import get_settings
from app.rules import CLASS_SEVERITY, limits, rule_catalogue, worst_class
from app.schemas.inventory import INT_TYPES, STRING_TYPES, Column, SchemaInventory, Table

# GoogleSQL reserved keywords (Cloud Spanner)
GOOGLESQL_RESERVED: set[str] = {
    "ALL", "AND", "ANY", "ARRAY", "AS", "ASC", "ASSERT_ROWS_MODIFIED", "AT", "BETWEEN", "BY",
    "CASE", "CAST", "COLLATE", "CONTAINS", "CREATE", "CROSS", "CUBE", "CURRENT", "DEFAULT",
    "DEFINE", "DESC", "DISTINCT", "ELSE", "END", "ENUM", "ESCAPE", "EXCEPT", "EXCLUDE",
    "EXISTS", "EXTRACT", "FALSE", "FETCH", "FOLLOWING", "FOR", "FROM", "FULL", "GROUP",
    "GROUPING", "GROUPS", "HASH", "HAVING", "IF", "IGNORE", "IN", "INNER", "INTERSECT",
    "INTERVAL", "INTO", "IS", "JOIN", "LATERAL", "LEFT", "LIKE", "LIMIT", "LOOKUP", "MERGE",
    "NATURAL", "NEW", "NO", "NOT", "NULL", "NULLS", "OF", "ON", "OR", "ORDER", "OUTER",
    "OVER", "PARTITION", "PRECEDING", "PROTO", "RANGE", "RECURSIVE", "RESPECT", "RIGHT",
    "ROLLUP", "ROWS", "SELECT", "SET", "SOME", "STRUCT", "TABLESAMPLE", "THEN", "TO",
    "TREAT", "TRUE", "UNBOUNDED", "UNION", "UNNEST", "USING", "WHEN", "WHERE", "WINDOW", "WITH",
}

LARGE_TABLE_THRESHOLD = 1_000_000


class CompatibilityAgent:
    """Runs deterministic compatibility rules against a SchemaInventory."""

    def assess(
        self,
        inventory: SchemaInventory,
        options: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        rules = rule_catalogue()
        lim = limits()
        findings: list[dict[str, Any]] = []
        seq = 0

        def emit(rule_id: str, obj: str, details: str, extra: dict[str, Any] | None = None) -> None:
            nonlocal seq
            seq += 1
            meta = rules[rule_id]
            cls = meta["classification"]
            findings.append(
                {
                    "id": f"F-{seq:04d}",
                    "rule_id": rule_id,
                    "object": obj,
                    "object_type": meta["object_type"],
                    "classification": cls,
                    "severity": CLASS_SEVERITY[cls],
                    "title": meta["title"],
                    "details": details,
                    "recommendation": meta["recommendation"],
                    "requires_approval": bool(meta.get("requires_approval", False)),
                    "approved": not bool(meta.get("requires_approval", False)),
                    "extra": extra or {},
                }
            )

        # Global index name tracking (Spanner index names are database-global)
        index_name_counts: dict[str, int] = {}
        for t in inventory.tables:
            for idx in t.indexes:
                index_name_counts[idx.name.lower()] = index_name_counts.get(idx.name.lower(), 0) + 1

        table_summaries: list[dict[str, Any]] = []

        for table in inventory.tables:
            t_classes: list[str] = []
            self._check_identifier(table.name, f"table:{table.name}", lim, emit)

            # Storage engine
            if table.engine and table.engine.lower() != "innodb":
                emit("ENGINE_NOT_INNODB", table.name, f"Engine is {table.engine} (not InnoDB).")
                t_classes.append("warning")

            # Volume note
            rc = table.row_count
            if rc is not None and rc >= LARGE_TABLE_THRESHOLD:
                emit("LARGE_TABLE", table.name, f"~{rc:,} rows; parallel keyset partitioning recommended.")

            # Primary key
            if not table.primary_key:
                emit("NO_PRIMARY_KEY", table.name, "Table defines no PRIMARY KEY.")
                t_classes.append("unsupported")
            else:
                first_pk = table.column(table.primary_key[0])
                if first_pk and (first_pk.is_auto_increment or first_pk.data_type in INT_TYPES):
                    if first_pk.is_auto_increment or (rc is not None and rc >= 100_000):
                        emit(
                            "SEQUENTIAL_PK_HOTSPOT",
                            f"{table.name}.{first_pk.name}",
                            f"Leading PK column '{first_pk.name}' ({first_pk.column_type}) is sequential/monotonic.",
                        )
                        t_classes.append("warning")
                if first_pk and first_pk.data_type in STRING_TYPES and first_pk.collation and first_pk.collation.lower().endswith("_ci"):
                    emit(
                        "CASE_INSENSITIVE_KEY",
                        f"{table.name}.PRIMARY({first_pk.name})",
                        f"PK column uses case-insensitive collation '{first_pk.collation}'.",
                    )
                    t_classes.append("warning")

            # Columns
            for col in table.columns:
                c_obj = f"{table.name}.{col.name}"
                self._check_identifier(col.name, c_obj, lim, emit)
                mapped = map_column(col, options)
                t_classes.append(mapped.classification)
                for rid in mapped.rule_ids:
                    if rid in rules:
                        emit(
                            rid,
                            c_obj,
                            "; ".join(mapped.notes) or f"{col.column_type} -> {mapped.ddl or 'UNSUPPORTED'}",
                            {"source_type": col.column_type, "target_type": mapped.ddl},
                        )

                if col.is_auto_increment:
                    emit("AUTO_INCREMENT", c_obj, f"AUTO_INCREMENT on {col.column_type} will be stripped.")
                    t_classes.append("convertible")

                if col.on_update_current_timestamp:
                    emit("ON_UPDATE_CURRENT_TIMESTAMP", c_obj, f"Column extra '{col.extra}' is not automatic in Spanner.")
                    t_classes.append("warning")

                if col.generation_expression:
                    emit("GENERATED_COLUMN", c_obj, f"Generated expression: {col.generation_expression}")
                    t_classes.append("warning")

                if col.charset and col.charset.lower() not in ("utf8mb4", "utf8", "utf8mb3", "ascii", "binary"):
                    emit("CHARSET_NOT_UTF8MB4", c_obj, f"Character set is '{col.charset}'.")
                    t_classes.append("warning")

                if col.default is not None and not _is_translatable_default(col):
                    emit("DEFAULT_NOT_TRANSLATED", c_obj, f"Default '{col.default}' will not be emitted automatically.")
                    t_classes.append("warning")

            # Foreign keys
            for fk in table.foreign_keys:
                fk_obj = f"{table.name}.{fk.name}"
                if fk.on_delete not in ("NO ACTION", "RESTRICT", "CASCADE"):
                    emit("FK_UNSUPPORTED_DELETE_ACTION", fk_obj, f"ON DELETE {fk.on_delete} is not supported by Spanner.")
                    t_classes.append("warning")
                if fk.on_update not in ("NO ACTION", "RESTRICT"):
                    emit("FK_ON_UPDATE_ACTION", fk_obj, f"ON UPDATE {fk.on_update} is not supported by Spanner.")
                    t_classes.append("warning")
                parent = inventory.table(fk.ref_table)
                if parent and parent.primary_key and table.primary_key[: len(parent.primary_key)] == fk.columns:
                    emit(
                        "INTERLEAVE_CANDIDATE",
                        fk_obj,
                        f"'{table.name}' PK starts with parent '{parent.name}' PK; candidate for INTERLEAVE IN PARENT.",
                    )

            # Check constraints
            for chk in table.checks:
                emit("CHECK_CONSTRAINT", f"{table.name}.{chk.name}", f"Clause: {chk.clause}")
                t_classes.append("convertible")

            # Secondary indexes
            for idx in table.indexes:
                idx_obj = f"{table.name}.{idx.name}"
                if idx.index_type == "FULLTEXT":
                    emit("INDEX_FULLTEXT", idx_obj, "FULLTEXT index cannot be converted directly.")
                    t_classes.append("unsupported")
                    continue
                if idx.index_type == "SPATIAL":
                    emit("INDEX_SPATIAL", idx_obj, "SPATIAL index cannot be converted directly.")
                    t_classes.append("unsupported")
                    continue
                if any(c.expression and not c.name for c in idx.columns):
                    emit("INDEX_EXPRESSION", idx_obj, "Index contains a functional expression.")
                    t_classes.append("unsupported")
                    continue
                if any(c.sub_part is not None for c in idx.columns):
                    emit("INDEX_PREFIX_LENGTH", idx_obj, "Prefix length on indexed column will be dropped.")
                    t_classes.append("warning")
                if index_name_counts.get(idx.name.lower(), 0) > 1:
                    emit(
                        "INDEX_RENAMED",
                        idx_obj,
                        f"Index name '{idx.name}' collides across tables; will be prefixed with '{table.name}_'.",
                    )
                    t_classes.append("convertible")
                if idx.unique:
                    has_nullable = any(
                        (table.column(c.name).nullable if c.name and table.column(c.name) else False)
                        for c in idx.columns
                    )
                    if has_nullable:
                        emit("UNIQUE_NULLABLE", idx_obj, "UNIQUE index includes nullable column(s); emitting NULL_FILTERED.")
                        t_classes.append("convertible")
                    for c in idx.columns:
                        col = table.column(c.name) if c.name else None
                        if col and col.data_type in STRING_TYPES and col.collation and col.collation.lower().endswith("_ci"):
                            emit(
                                "CASE_INSENSITIVE_KEY",
                                f"{idx_obj}({col.name})",
                                f"Unique index column uses case-insensitive collation '{col.collation}'.",
                            )
                            t_classes.append("warning")

            table_summaries.append(
                {
                    "table": table.name,
                    "columns": len(table.columns),
                    "row_count": table.row_count,
                    "classification": worst_class(t_classes),
                }
            )

        # Non-table objects
        for v in inventory.views:
            emit("VIEW_MANUAL", v.name, f"View '{v.name}' is not converted automatically.")
        for tr in inventory.triggers:
            emit("TRIGGER_UNSUPPORTED", tr.name, f"Trigger '{tr.name}' on table '{tr.table}' is unsupported.")
        for r in inventory.routines:
            emit("ROUTINE_UNSUPPORTED", r.name, f"{r.type.upper()} '{r.name}' is unsupported.")
        for ev in inventory.events:
            emit("EVENT_UNSUPPORTED", ev.name, f"Scheduled event '{ev.name}' is unsupported.")

        # Source binlog readiness (if discovered from live MySQL)
        self._check_binlog(inventory, emit)

        counts = {"supported": 0, "convertible": 0, "warning": 0, "unsupported": 0}
        for f in findings:
            counts[f["classification"]] = counts.get(f["classification"], 0) + 1

        pending_approvals = sum(1 for f in findings if f["requires_approval"] and not f["approved"])
        overall = worst_class([f["classification"] for f in findings] + [t["classification"] for t in table_summaries])

        return {
            "database": inventory.database,
            "assessed_at": datetime.now(timezone.utc).isoformat(),
            "inventory_checksum": inventory.structural_checksum(),
            "overall_classification": overall,
            "summary": {
                "tables": len(inventory.tables),
                "findings_total": len(findings),
                "by_classification": counts,
                "pending_approvals": pending_approvals,
                "ready_for_ddl": pending_approvals == 0 and counts["unsupported"] == 0,
            },
            "tables": table_summaries,
            "findings": findings,
        }

    def _check_identifier(self, name: str, obj: str, lim: dict[str, Any], emit) -> None:
        if len(name) > lim["identifier_max_length"]:
            emit("IDENTIFIER_TOO_LONG", obj, f"Length {len(name)} exceeds {lim['identifier_max_length']}.")
        if name.upper() in GOOGLESQL_RESERVED:
            emit("RESERVED_KEYWORD", obj, f"'{name}' is a GoogleSQL reserved keyword; will be backtick-quoted.")

    def _check_binlog(self, inventory: SchemaInventory, emit) -> None:
        bl = inventory.source.binlog
        if not bl:
            return
        log_bin = str(bl.get("log_bin", "")).upper()
        if log_bin in ("OFF", "0", "FALSE"):
            emit("BINLOG_DISABLED", "mysql.binlog", "log_bin is OFF.")
            return
        fmt = str(bl.get("binlog_format", "")).upper()
        if fmt and fmt != "ROW":
            emit("BINLOG_FORMAT_NOT_ROW", "mysql.binlog", f"binlog_format is '{fmt}', expected 'ROW'.")
        img = str(bl.get("binlog_row_image", "")).upper()
        if img and img != "FULL":
            emit("BINLOG_ROW_IMAGE_NOT_FULL", "mysql.binlog", f"binlog_row_image is '{img}', expected 'FULL'.")
        ret = bl.get("retention_seconds")
        min_ret = get_settings().cdc_min_binlog_retention_seconds
        if isinstance(ret, int) and 0 < ret < min_ret:
            emit(
                "BINLOG_RETENTION_SHORT",
                "mysql.binlog",
                f"Binlog retention is {ret}s ({ret/3600:.1f}h); recommended >= {min_ret}s.",
            )


def _is_translatable_default(col: Column) -> bool:
    if col.default is None:
        return True
    d = col.default.strip().upper()
    if d in ("NULL", "CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP()", "NOW()", "TRUE", "FALSE"):
        return True
    if not col.default_is_expression:
        return True
    return False
