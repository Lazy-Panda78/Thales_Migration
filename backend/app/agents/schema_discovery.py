"""Schema Discovery Agent: inspects MySQL INFORMATION_SCHEMA (metadata-only) or parses MySQL DDL via SQLGlot."""
from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any

import sqlglot
from sqlglot import exp

from app.connectors.base import SourceAdapter
from app.schemas.inventory import (
    CheckConstraint,
    Column,
    ForeignKey,
    Index,
    IndexColumn,
    NamedObject,
    SchemaInventory,
    SourceInfo,
    Table,
)

_MYSQL_BINLOG_VARS = (
    "log_bin",
    "binlog_format",
    "binlog_row_image",
    "binlog_expire_logs_seconds",
    "expire_logs_days",
    "gtid_mode",
    "enforce_gtid_consistency",
    "server_id",
    "character_set_server",
    "time_zone",
    "system_time_zone",
    "version",
    "version_comment",
)


class SchemaDiscoveryAgent:
    """Discovers tables, columns, keys, indexes, constraints, non-table objects, and binlog readiness."""

    def discover(
        self,
        source: SourceAdapter,
        database: str | None = None,
        *,
        include_tables: list[str] | None = None,
        exclude_tables: list[str] | None = None,
        exact_counts: bool = False,
    ) -> SchemaInventory:
        engine = str(getattr(source, "engine", "mysql") or "mysql").lower()
        if engine == "postgresql":
            return self._discover_postgres(
                source, database=database, include_tables=include_tables, exclude_tables=exclude_tables, exact_counts=exact_counts
            )
        if engine == "sqlite":
            return self._discover_sqlite(
                source, database=database, include_tables=include_tables, exclude_tables=exclude_tables, exact_counts=exact_counts
            )
        if engine == "mssql":
            return self._discover_mssql(
                source, database=database, include_tables=include_tables, exclude_tables=exclude_tables, exact_counts=exact_counts
            )
        if engine == "oracle":
            return self._discover_oracle(
                source, database=database, include_tables=include_tables, exclude_tables=exclude_tables, exact_counts=exact_counts
            )

        db = database or source.database
        src_info = self._collect_source_info(source)

        tables_rows = source.query(
            """
            SELECT TABLE_NAME, ENGINE, TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH,
                   AUTO_INCREMENT, TABLE_COLLATION, TABLE_COMMENT
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_NAME
            """,
            (db,),
        )

        include_set = {t.lower() for t in include_tables} if include_tables else None
        exclude_set = {t.lower() for t in exclude_tables} if exclude_tables else set()

        selected_tables = [
            r for r in tables_rows
            if (include_set is None or r["TABLE_NAME"].lower() in include_set)
            and r["TABLE_NAME"].lower() not in exclude_set
        ]
        selected_names = {r["TABLE_NAME"] for r in selected_tables}

        columns_by_table = self._collect_columns(source, db, selected_names)
        indexes_by_table, pk_by_table = self._collect_indexes(source, db, selected_names)
        fks_by_table = self._collect_foreign_keys(source, db, selected_names)
        checks_by_table = self._collect_checks(source, db, selected_names)

        tables: list[Table] = []
        for r in selected_tables:
            tname = r["TABLE_NAME"]
            exact = source.count(tname) if exact_counts else None
            tables.append(
                Table(
                    name=tname,
                    engine=r.get("ENGINE"),
                    row_estimate=int(r["TABLE_ROWS"]) if r.get("TABLE_ROWS") is not None else None,
                    exact_row_count=exact,
                    data_length=int(r["DATA_LENGTH"]) if r.get("DATA_LENGTH") is not None else None,
                    index_length=int(r["INDEX_LENGTH"]) if r.get("INDEX_LENGTH") is not None else None,
                    auto_increment=int(r["AUTO_INCREMENT"]) if r.get("AUTO_INCREMENT") is not None else None,
                    collation=r.get("TABLE_COLLATION"),
                    comment=r.get("TABLE_COMMENT") or None,
                    columns=columns_by_table.get(tname, []),
                    primary_key=pk_by_table.get(tname, []),
                    indexes=indexes_by_table.get(tname, []),
                    foreign_keys=fks_by_table.get(tname, []),
                    checks=checks_by_table.get(tname, []),
                )
            )

        return SchemaInventory(
            database=db,
            discovered_at=datetime.now(timezone.utc).isoformat(),
            origin="information_schema",
            source=src_info,
            tables=tables,
            views=self._collect_views(source, db),
            triggers=self._collect_triggers(source, db),
            routines=self._collect_routines(source, db),
            events=self._collect_events(source, db),
        )

    # ------------------------------------------------------------------ metadata queries
    def _collect_source_info(self, source: SourceAdapter) -> SourceInfo:
        vars_map: dict[str, str] = {}
        if hasattr(source, "server_variables"):
            try:
                vars_map = source.server_variables(_MYSQL_BINLOG_VARS)
            except Exception:  # noqa: BLE001
                vars_map = {}

        retention_sec: int | None = None
        if vars_map.get("binlog_expire_logs_seconds") is not None:
            try:
                retention_sec = int(vars_map["binlog_expire_logs_seconds"])
            except ValueError:
                pass
        elif vars_map.get("expire_logs_days") is not None:
            try:
                retention_sec = int(vars_map["expire_logs_days"]) * 86400
            except ValueError:
                pass

        binlog = {
            "log_bin": vars_map.get("log_bin"),
            "binlog_format": vars_map.get("binlog_format"),
            "binlog_row_image": vars_map.get("binlog_row_image"),
            "retention_seconds": retention_sec,
            "gtid_mode": vars_map.get("gtid_mode"),
            "enforce_gtid_consistency": vars_map.get("enforce_gtid_consistency"),
            "server_id": vars_map.get("server_id"),
        }
        pos = None
        try:
            pos = source.binlog_position()
        except Exception:  # noqa: BLE001
            pos = None

        return SourceInfo(
            version=vars_map.get("version"),
            version_comment=vars_map.get("version_comment"),
            character_set=vars_map.get("character_set_server"),
            time_zone=vars_map.get("time_zone") or vars_map.get("system_time_zone"),
            binlog={k: v for k, v in binlog.items() if v is not None},
            binlog_position=pos,
        )

    def _collect_columns(self, source: SourceAdapter, db: str, tables: set[str]) -> dict[str, list[Column]]:
        rows = source.query(
            """
            SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, DATA_TYPE, COLUMN_TYPE,
                   IS_NULLABLE, COLUMN_DEFAULT, CHARACTER_MAXIMUM_LENGTH,
                   NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION,
                   EXTRA, GENERATION_EXPRESSION, CHARACTER_SET_NAME,
                   COLLATION_NAME, COLUMN_COMMENT
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = %s
            ORDER BY TABLE_NAME, ORDINAL_POSITION
            """,
            (db,),
        )
        out: dict[str, list[Column]] = {}
        for r in rows:
            tname = r["TABLE_NAME"]
            if tname not in tables:
                continue
            extra = (r.get("EXTRA") or "").strip()
            extra_l = extra.lower()
            col_type = (r.get("COLUMN_TYPE") or r.get("DATA_TYPE") or "").strip()
            gen_expr = (r.get("GENERATION_EXPRESSION") or "").strip() or None
            out.setdefault(tname, []).append(
                Column(
                    name=r["COLUMN_NAME"],
                    ordinal=int(r["ORDINAL_POSITION"]),
                    data_type=(r["DATA_TYPE"] or "").lower(),
                    column_type=col_type,
                    nullable=(r.get("IS_NULLABLE") or "YES").upper() == "YES",
                    default=str(r["COLUMN_DEFAULT"]) if r.get("COLUMN_DEFAULT") is not None else None,
                    default_is_expression="default_generated" in extra_l,
                    char_max_length=int(r["CHARACTER_MAXIMUM_LENGTH"]) if r.get("CHARACTER_MAXIMUM_LENGTH") is not None else None,
                    numeric_precision=int(r["NUMERIC_PRECISION"]) if r.get("NUMERIC_PRECISION") is not None else None,
                    numeric_scale=int(r["NUMERIC_SCALE"]) if r.get("NUMERIC_SCALE") is not None else None,
                    datetime_precision=int(r["DATETIME_PRECISION"]) if r.get("DATETIME_PRECISION") is not None else None,
                    extra=extra,
                    is_auto_increment="auto_increment" in extra_l,
                    is_unsigned="unsigned" in col_type.lower(),
                    generation_expression=gen_expr,
                    is_stored_generated="stored generated" in extra_l,
                    charset=r.get("CHARACTER_SET_NAME"),
                    collation=r.get("COLLATION_NAME"),
                    comment=r.get("COLUMN_COMMENT") or None,
                )
            )
        return out

    def _collect_indexes(
        self, source: SourceAdapter, db: str, tables: set[str]
    ) -> tuple[dict[str, list[Index]], dict[str, list[str]]]:
        try:
            rows = source.query(
                """
                SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME,
                       COLLATION, SUB_PART, INDEX_TYPE, EXPRESSION
                FROM INFORMATION_SCHEMA.STATISTICS
                WHERE TABLE_SCHEMA = %s
                ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX
                """,
                (db,),
            )
        except Exception:  # MySQL 5.7 lacks EXPRESSION column
            rows = source.query(
                """
                SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME,
                       COLLATION, SUB_PART, INDEX_TYPE
                FROM INFORMATION_SCHEMA.STATISTICS
                WHERE TABLE_SCHEMA = %s
                ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX
                """,
                (db,),
            )

        grouped: dict[tuple[str, str], dict[str, Any]] = {}
        for r in rows:
            tname = r["TABLE_NAME"]
            if tname not in tables:
                continue
            iname = r["INDEX_NAME"]
            key = (tname, iname)
            entry = grouped.setdefault(
                key,
                {
                    "table": tname,
                    "name": iname,
                    "unique": int(r.get("NON_UNIQUE", 1)) == 0,
                    "is_primary": iname.upper() == "PRIMARY",
                    "index_type": (r.get("INDEX_TYPE") or "BTREE").upper(),
                    "columns": [],
                },
            )
            entry["columns"].append(
                IndexColumn(
                    name=r.get("COLUMN_NAME"),
                    sub_part=int(r["SUB_PART"]) if r.get("SUB_PART") is not None else None,
                    descending=(r.get("COLLATION") or "A").upper() == "D",
                    expression=r.get("EXPRESSION"),
                )
            )

        indexes_by_table: dict[str, list[Index]] = {}
        pk_by_table: dict[str, list[str]] = {}
        for entry in grouped.values():
            idx = Index(
                name=entry["name"],
                unique=entry["unique"],
                is_primary=entry["is_primary"],
                index_type=entry["index_type"],
                columns=entry["columns"],
            )
            if idx.is_primary:
                pk_by_table[entry["table"]] = [c.name for c in idx.columns if c.name]
            else:
                indexes_by_table.setdefault(entry["table"], []).append(idx)
        return indexes_by_table, pk_by_table

    def _collect_foreign_keys(self, source: SourceAdapter, db: str, tables: set[str]) -> dict[str, list[ForeignKey]]:
        rows = source.query(
            """
            SELECT k.TABLE_NAME, k.CONSTRAINT_NAME, k.COLUMN_NAME,
                   k.REFERENCED_TABLE_NAME, k.REFERENCED_COLUMN_NAME,
                   k.ORDINAL_POSITION, rc.DELETE_RULE, rc.UPDATE_RULE
            FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE k
            JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
              ON rc.CONSTRAINT_SCHEMA = k.TABLE_SCHEMA
             AND rc.TABLE_NAME = k.TABLE_NAME
             AND rc.CONSTRAINT_NAME = k.CONSTRAINT_NAME
            WHERE k.TABLE_SCHEMA = %s AND k.REFERENCED_TABLE_NAME IS NOT NULL
            ORDER BY k.TABLE_NAME, k.CONSTRAINT_NAME, k.ORDINAL_POSITION
            """,
            (db,),
        )
        grouped: dict[tuple[str, str], dict[str, Any]] = {}
        for r in rows:
            tname = r["TABLE_NAME"]
            if tname not in tables:
                continue
            cname = r["CONSTRAINT_NAME"]
            entry = grouped.setdefault(
                (tname, cname),
                {
                    "table": tname,
                    "name": cname,
                    "columns": [],
                    "ref_table": r["REFERENCED_TABLE_NAME"],
                    "ref_columns": [],
                    "on_delete": (r.get("DELETE_RULE") or "NO ACTION").upper(),
                    "on_update": (r.get("UPDATE_RULE") or "NO ACTION").upper(),
                },
            )
            entry["columns"].append(r["COLUMN_NAME"])
            entry["ref_columns"].append(r["REFERENCED_COLUMN_NAME"])

        out: dict[str, list[ForeignKey]] = {}
        for e in grouped.values():
            out.setdefault(e["table"], []).append(
                ForeignKey(
                    name=e["name"],
                    columns=e["columns"],
                    ref_table=e["ref_table"],
                    ref_columns=e["ref_columns"],
                    on_delete=e["on_delete"],
                    on_update=e["on_update"],
                )
            )
        return out

    def _collect_checks(self, source: SourceAdapter, db: str, tables: set[str]) -> dict[str, list[CheckConstraint]]:
        try:
            rows = source.query(
                """
                SELECT tc.TABLE_NAME, tc.CONSTRAINT_NAME, cc.CHECK_CLAUSE
                FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
                JOIN INFORMATION_SCHEMA.CHECK_CONSTRAINTS cc
                  ON cc.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA
                 AND cc.CONSTRAINT_NAME = tc.CONSTRAINT_NAME
                WHERE tc.TABLE_SCHEMA = %s AND tc.CONSTRAINT_TYPE = 'CHECK'
                ORDER BY tc.TABLE_NAME, tc.CONSTRAINT_NAME
                """,
                (db,),
            )
        except Exception:  # MySQL < 8.0.16 lacks CHECK_CONSTRAINTS
            return {}
        out: dict[str, list[CheckConstraint]] = {}
        for r in rows:
            tname = r["TABLE_NAME"]
            if tname not in tables:
                continue
            out.setdefault(tname, []).append(
                CheckConstraint(name=r["CONSTRAINT_NAME"], clause=r["CHECK_CLAUSE"])
            )
        return out

    def _collect_views(self, source: SourceAdapter, db: str) -> list[NamedObject]:
        try:
            rows = source.query(
                "SELECT TABLE_NAME, IS_UPDATABLE FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME",
                (db,),
            )
            return [NamedObject(name=r["TABLE_NAME"], type="view", details={"updatable": r.get("IS_UPDATABLE")}) for r in rows]
        except Exception:
            return []

    def _collect_triggers(self, source: SourceAdapter, db: str) -> list[NamedObject]:
        try:
            rows = source.query(
                """
                SELECT TRIGGER_NAME, EVENT_OBJECT_TABLE, EVENT_MANIPULATION, ACTION_TIMING
                FROM INFORMATION_SCHEMA.TRIGGERS WHERE TRIGGER_SCHEMA = %s ORDER BY TRIGGER_NAME
                """,
                (db,),
            )
            return [
                NamedObject(
                    name=r["TRIGGER_NAME"],
                    type="trigger",
                    table=r.get("EVENT_OBJECT_TABLE"),
                    details={"event": r.get("EVENT_MANIPULATION"), "timing": r.get("ACTION_TIMING")},
                )
                for r in rows
            ]
        except Exception:
            return []

    def _collect_routines(self, source: SourceAdapter, db: str) -> list[NamedObject]:
        try:
            rows = source.query(
                """
                SELECT ROUTINE_NAME, ROUTINE_TYPE FROM INFORMATION_SCHEMA.ROUTINES
                WHERE ROUTINE_SCHEMA = %s ORDER BY ROUTINE_NAME
                """,
                (db,),
            )
            return [
                NamedObject(name=r["ROUTINE_NAME"], type=(r.get("ROUTINE_TYPE") or "PROCEDURE").lower())
                for r in rows
            ]
        except Exception:
            return []

    def _collect_events(self, source: SourceAdapter, db: str) -> list[NamedObject]:
        try:
            rows = source.query(
                "SELECT EVENT_NAME, STATUS FROM INFORMATION_SCHEMA.EVENTS WHERE EVENT_SCHEMA = %s ORDER BY EVENT_NAME",
                (db,),
            )
            return [NamedObject(name=r["EVENT_NAME"], type="event", details={"status": r.get("STATUS")}) for r in rows]
        except Exception:
            return []

    # ------------------------------------------------------------------ PostgreSQL live discovery
    def _discover_postgres(
        self,
        source: SourceAdapter,
        database: str | None = None,
        *,
        include_tables: list[str] | None = None,
        exclude_tables: list[str] | None = None,
        exact_counts: bool = False,
    ) -> SchemaInventory:
        db = database or source.database
        schema = str(getattr(source, "schema", "public") or "public")
        pg_vars = source.server_variables(
            ("server_version", "server_encoding", "TimeZone", "wal_level", "max_replication_slots", "max_wal_senders")
        )
        src_info = SourceInfo(
            version=pg_vars.get("server_version"),
            version_comment="PostgreSQL",
            character_set=pg_vars.get("server_encoding"),
            time_zone=pg_vars.get("TimeZone"),
            binlog={k: v for k, v in pg_vars.items() if k in ("wal_level", "max_replication_slots", "max_wal_senders")},
            binlog_position=source.binlog_position(),
        )

        tables_rows = source.query(
            """
            SELECT c.relname AS table_name,
                   COALESCE(s.n_live_tup, 0) AS row_estimate,
                   pg_relation_size(c.oid) AS data_length,
                   pg_indexes_size(c.oid) AS index_length,
                   obj_description(c.oid, 'pg_class') AS table_comment
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
            WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
            ORDER BY c.relname
            """,
            (schema,),
        )
        include_set = {t.lower() for t in include_tables} if include_tables else None
        exclude_set = {t.lower() for t in exclude_tables} if exclude_tables else set()
        selected_tables = [
            r for r in tables_rows
            if (include_set is None or r["table_name"].lower() in include_set)
            and r["table_name"].lower() not in exclude_set
        ]
        selected_names = {r["table_name"] for r in selected_tables}

        col_rows = source.query(
            """
            SELECT table_name, column_name, ordinal_position, data_type, udt_name,
                   is_nullable, column_default, character_maximum_length,
                   numeric_precision, numeric_scale, datetime_precision,
                   is_identity, is_generated, generation_expression
            FROM information_schema.columns
            WHERE table_schema = %s
            ORDER BY table_name, ordinal_position
            """,
            (schema,),
        )
        cols_by_table: dict[str, list[Column]] = {}
        for r in col_rows:
            tname = r["table_name"]
            if tname not in selected_names:
                continue
            dt = str(r["data_type"]).lower()
            udt = str(r.get("udt_name") or dt).lower()
            if dt == "array" or udt.startswith("_"):
                dt = "array"
            elif dt == "user-defined":
                dt = udt if udt in ("citext", "uuid", "inet", "cidr", "macaddr", "jsonb") else "user-defined"
            default_val = r.get("column_default")
            is_auto = (r.get("is_identity") == "YES") or (isinstance(default_val, str) and "nextval(" in default_val.lower())
            is_gen = str(r.get("is_generated") or "NEVER").upper() != "NEVER"
            cols_by_table.setdefault(tname, []).append(
                Column(
                    name=r["column_name"],
                    ordinal=int(r["ordinal_position"]),
                    data_type=dt,
                    column_type=udt if dt in ("user-defined", "array") else dt,
                    nullable=r["is_nullable"] == "YES",
                    default=str(default_val) if default_val is not None else None,
                    char_max_length=int(r["character_maximum_length"]) if r.get("character_maximum_length") is not None else None,
                    numeric_precision=int(r["numeric_precision"]) if r.get("numeric_precision") is not None else None,
                    numeric_scale=int(r["numeric_scale"]) if r.get("numeric_scale") is not None else None,
                    datetime_precision=int(r["datetime_precision"]) if r.get("datetime_precision") is not None else None,
                    extra="auto_increment" if is_auto else "",
                    is_auto_increment=is_auto,
                    generation_expression=r.get("generation_expression") if is_gen else None,
                    is_stored_generated=is_gen,
                )
            )

        idx_rows = source.query(
            """
            SELECT t.relname AS table_name,
                   i.relname AS index_name,
                   ix.indisprimary AS is_primary,
                   ix.indisunique AS is_unique,
                   am.amname AS index_type,
                   a.attname AS column_name,
                   ord.pos AS seq
            FROM pg_index ix
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN pg_am am ON am.oid = i.relam
            JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS ord(attnum, pos) ON true
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ord.attnum
            WHERE n.nspname = %s AND ord.pos <= ix.indnkeyatts
            ORDER BY t.relname, i.relname, ord.pos
            """,
            (schema,),
        )
        pk_by_table: dict[str, list[str]] = {}
        idx_grouped: dict[tuple[str, str], dict[str, Any]] = {}
        for r in idx_rows:
            tname = r["table_name"]
            if tname not in selected_names:
                continue
            if r["is_primary"]:
                pk_by_table.setdefault(tname, []).append(r["column_name"])
            else:
                key = (tname, r["index_name"])
                entry = idx_grouped.setdefault(
                    key,
                    {
                        "name": r["index_name"],
                        "unique": bool(r["is_unique"]),
                        "index_type": str(r.get("index_type") or "BTREE").upper(),
                        "columns": [],
                    },
                )
                entry["columns"].append(IndexColumn(name=r["column_name"]))
        idx_by_table: dict[str, list[Index]] = {}
        for (tname, _), entry in idx_grouped.items():
            idx_by_table.setdefault(tname, []).append(Index(**entry))

        fk_rows = source.query(
            """
            SELECT tc.table_name, tc.constraint_name, kcu.column_name, kcu.ordinal_position,
                   ccu.table_name AS ref_table, ccu.column_name AS ref_column,
                   rc.delete_rule, rc.update_rule
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
            JOIN information_schema.constraint_column_usage ccu
              ON ccu.constraint_name = tc.constraint_name AND ccu.table_schema = tc.table_schema
            JOIN information_schema.referential_constraints rc
              ON rc.constraint_name = tc.constraint_name AND rc.constraint_schema = tc.table_schema
            WHERE tc.table_schema = %s AND tc.constraint_type = 'FOREIGN KEY'
            ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position
            """,
            (schema,),
        )
        fk_grouped: dict[tuple[str, str], dict[str, Any]] = {}
        for r in fk_rows:
            tname = r["table_name"]
            if tname not in selected_names:
                continue
            entry = fk_grouped.setdefault(
                (tname, r["constraint_name"]),
                {
                    "name": r["constraint_name"],
                    "columns": [],
                    "ref_table": r["ref_table"],
                    "ref_columns": [],
                    "on_delete": r.get("delete_rule") or "NO ACTION",
                    "on_update": r.get("update_rule") or "NO ACTION",
                },
            )
            if r["column_name"] not in entry["columns"]:
                entry["columns"].append(r["column_name"])
                entry["ref_columns"].append(r["ref_column"])
        fks_by_table: dict[str, list[ForeignKey]] = {}
        for (tname, _), entry in fk_grouped.items():
            fks_by_table.setdefault(tname, []).append(ForeignKey(**entry))

        tables = [
            Table(
                name=r["table_name"],
                engine="PostgreSQL",
                row_estimate=int(r["row_estimate"]) if r.get("row_estimate") is not None else None,
                exact_row_count=source.count(r["table_name"]) if exact_counts else None,
                data_length=int(r["data_length"]) if r.get("data_length") is not None else None,
                index_length=int(r["index_length"]) if r.get("index_length") is not None else None,
                comment=r.get("table_comment") or None,
                columns=cols_by_table.get(r["table_name"], []),
                primary_key=pk_by_table.get(r["table_name"], []),
                indexes=idx_by_table.get(r["table_name"], []),
                foreign_keys=fks_by_table.get(r["table_name"], []),
            )
            for r in selected_tables
        ]
        return SchemaInventory(
            database=db,
            discovered_at=datetime.now(timezone.utc).isoformat(),
            origin="postgresql_catalog",
            source=src_info,
            tables=tables,
        )

    # ------------------------------------------------------------------ SQLite live discovery
    def _discover_sqlite(
        self,
        source: SourceAdapter,
        database: str | None = None,
        *,
        include_tables: list[str] | None = None,
        exclude_tables: list[str] | None = None,
        exact_counts: bool = False,
    ) -> SchemaInventory:
        db = database or source.database
        sv = source.server_variables(("version",))
        src_info = SourceInfo(version=sv.get("version"), version_comment="SQLite", character_set="UTF-8")

        rows = source.query(
            "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        include_set = {t.lower() for t in include_tables} if include_tables else None
        exclude_set = {t.lower() for t in exclude_tables} if exclude_tables else set()
        selected = [
            r for r in rows
            if (include_set is None or r["name"].lower() in include_set)
            and r["name"].lower() not in exclude_set
        ]

        tables: list[Table] = []
        for r in selected:
            tname = r["name"]
            qt = '"' + tname.replace('"', '""') + '"'
            col_info = source.query(f"PRAGMA table_info({qt})")
            cols: list[Column] = []
            pk_pairs: list[tuple[int, str]] = []
            for idx_i, c in enumerate(col_info, start=1):
                raw_t = (c.get("type") or "TEXT").strip()
                base_t, char_len, num_p, num_s = self._normalize_sql_type(raw_t)
                pk_ord = int(c.get("pk") or 0)
                if pk_ord > 0:
                    pk_pairs.append((pk_ord, c["name"]))
                nullable = (not bool(c.get("notnull"))) and pk_ord == 0
                cols.append(
                    Column(
                        name=c["name"],
                        ordinal=idx_i,
                        data_type=base_t,
                        column_type=raw_t or base_t,
                        nullable=nullable,
                        default=str(c["dflt_value"]) if c.get("dflt_value") is not None else None,
                        char_max_length=char_len,
                        numeric_precision=num_p,
                        numeric_scale=num_s,
                    )
                )
            pk_cols = [name for _, name in sorted(pk_pairs)]

            # Indexes
            indexes: list[Index] = []
            for ix in source.query(f"PRAGMA index_list({qt})"):
                if str(ix.get("origin") or "") == "pk":
                    continue
                iname = ix["name"]
                qi = '"' + iname.replace('"', '""') + '"'
                icols = [IndexColumn(name=ic["name"]) for ic in source.query(f"PRAGMA index_info({qi})") if ic.get("name")]
                if icols:
                    indexes.append(Index(name=iname, unique=bool(ix.get("unique")), columns=icols))

            # Foreign keys
            fk_groups: dict[int, dict[str, Any]] = {}
            for fk in source.query(f"PRAGMA foreign_key_list({qt})"):
                fid = int(fk["id"])
                entry = fk_groups.setdefault(
                    fid,
                    {
                        "name": f"fk_{tname}_{fid}",
                        "columns": [],
                        "ref_table": fk["table"],
                        "ref_columns": [],
                        "on_delete": fk.get("on_delete") or "NO ACTION",
                        "on_update": fk.get("on_update") or "NO ACTION",
                    },
                )
                entry["columns"].append(fk["from"])
                entry["ref_columns"].append(fk["to"])
            fks = [ForeignKey(**v) for _, v in sorted(fk_groups.items())]

            cnt = source.count(tname) if exact_counts else None
            tables.append(
                Table(
                    name=tname,
                    engine="SQLite",
                    row_estimate=cnt if cnt is not None else source.count(tname),
                    exact_row_count=cnt,
                    columns=cols,
                    primary_key=pk_cols,
                    indexes=indexes,
                    foreign_keys=fks,
                )
            )

        views = [
            NamedObject(name=v["name"], type="view")
            for v in source.query("SELECT name FROM sqlite_master WHERE type='view' ORDER BY name")
        ]
        triggers = [
            NamedObject(name=tr["name"], type="trigger", table=tr.get("tbl_name"))
            for tr in source.query("SELECT name, tbl_name FROM sqlite_master WHERE type='trigger' ORDER BY name")
        ]
        return SchemaInventory(
            database=db,
            discovered_at=datetime.now(timezone.utc).isoformat(),
            origin="sqlite_master",
            source=src_info,
            tables=tables,
            views=views,
            triggers=triggers,
        )

    # ------------------------------------------------------------------ MSSQL & Oracle live discovery
    def _discover_mssql(
        self,
        source: SourceAdapter,
        database: str | None = None,
        *,
        include_tables: list[str] | None = None,
        exclude_tables: list[str] | None = None,
        exact_counts: bool = False,
    ) -> SchemaInventory:
        db = database or source.database
        schema = str(getattr(source, "schema", "dbo") or "dbo")
        sv = source.server_variables(("version",))
        src_info = SourceInfo(version=sv.get("version"), version_comment="Microsoft SQL Server")
        trows = source.query(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
            (schema,),
        )
        include_set = {t.lower() for t in include_tables} if include_tables else None
        exclude_set = {t.lower() for t in exclude_tables} if exclude_tables else set()
        selected = [
            r["TABLE_NAME"] for r in trows
            if (include_set is None or r["TABLE_NAME"].lower() in include_set)
            and r["TABLE_NAME"].lower() not in exclude_set
        ]
        cols_by_table: dict[str, list[Column]] = {}
        for r in source.query(
            """
            SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, DATA_TYPE, IS_NULLABLE,
                   COLUMN_DEFAULT, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE
            FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION
            """,
            (schema,),
        ):
            tname = r["TABLE_NAME"]
            if tname not in selected:
                continue
            dt = str(r["DATA_TYPE"]).lower()
            cols_by_table.setdefault(tname, []).append(
                Column(
                    name=r["COLUMN_NAME"],
                    ordinal=int(r["ORDINAL_POSITION"]),
                    data_type=dt,
                    column_type=dt,
                    nullable=r["IS_NULLABLE"] == "YES",
                    default=str(r["COLUMN_DEFAULT"]) if r.get("COLUMN_DEFAULT") is not None else None,
                    char_max_length=int(r["CHARACTER_MAXIMUM_LENGTH"]) if (r.get("CHARACTER_MAXIMUM_LENGTH") or 0) > 0 else None,
                    numeric_precision=int(r["NUMERIC_PRECISION"]) if r.get("NUMERIC_PRECISION") is not None else None,
                    numeric_scale=int(r["NUMERIC_SCALE"]) if r.get("NUMERIC_SCALE") is not None else None,
                )
            )
        pk_by_table: dict[str, list[str]] = {}
        for r in source.query(
            """
            SELECT ku.TABLE_NAME, ku.COLUMN_NAME
            FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
            JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE ku ON tc.CONSTRAINT_NAME = ku.CONSTRAINT_NAME AND tc.TABLE_SCHEMA = ku.TABLE_SCHEMA
            WHERE tc.TABLE_SCHEMA = %s AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
            ORDER BY ku.TABLE_NAME, ku.ORDINAL_POSITION
            """,
            (schema,),
        ):
            pk_by_table.setdefault(r["TABLE_NAME"], []).append(r["COLUMN_NAME"])

        tables = [
            Table(
                name=tname,
                engine="SQL Server",
                exact_row_count=source.count(tname) if exact_counts else None,
                columns=cols_by_table.get(tname, []),
                primary_key=pk_by_table.get(tname, []),
            )
            for tname in selected
        ]
        return SchemaInventory(
            database=db, discovered_at=datetime.now(timezone.utc).isoformat(), origin="mssql_information_schema",
            source=src_info, tables=tables,
        )

    def _discover_oracle(
        self,
        source: SourceAdapter,
        database: str | None = None,
        *,
        include_tables: list[str] | None = None,
        exclude_tables: list[str] | None = None,
        exact_counts: bool = False,
    ) -> SchemaInventory:
        db = database or source.database
        sv = source.server_variables(("version",))
        src_info = SourceInfo(version=sv.get("version"), version_comment="Oracle Database")
        trows = source.query("SELECT table_name, num_rows FROM user_tables ORDER BY table_name")
        include_set = {t.lower() for t in include_tables} if include_tables else None
        exclude_set = {t.lower() for t in exclude_tables} if exclude_tables else set()
        selected = [
            r for r in trows
            if (include_set is None or r["TABLE_NAME"].lower() in include_set)
            and r["TABLE_NAME"].lower() not in exclude_set
        ]
        selected_names = {r["TABLE_NAME"] for r in selected}
        cols_by_table: dict[str, list[Column]] = {}
        for r in source.query(
            """
            SELECT table_name, column_name, column_id, data_type, nullable,
                   char_length, data_precision, data_scale
            FROM user_tab_columns ORDER BY table_name, column_id
            """
        ):
            tname = r["TABLE_NAME"]
            if tname not in selected_names:
                continue
            dt, _, _, _ = self._normalize_sql_type(str(r["DATA_TYPE"]))
            cols_by_table.setdefault(tname, []).append(
                Column(
                    name=r["COLUMN_NAME"],
                    ordinal=int(r["COLUMN_ID"]),
                    data_type=dt,
                    column_type=str(r["DATA_TYPE"]),
                    nullable=r["NULLABLE"] == "Y",
                    char_max_length=int(r["CHAR_LENGTH"]) if (r.get("CHAR_LENGTH") or 0) > 0 else None,
                    numeric_precision=int(r["DATA_PRECISION"]) if r.get("DATA_PRECISION") is not None else None,
                    numeric_scale=int(r["DATA_SCALE"]) if r.get("DATA_SCALE") is not None else None,
                )
            )
        pk_by_table: dict[str, list[str]] = {}
        for r in source.query(
            """
            SELECT c.table_name, cc.column_name
            FROM user_constraints c
            JOIN user_cons_columns cc ON c.constraint_name = cc.constraint_name
            WHERE c.constraint_type = 'P'
            ORDER BY c.table_name, cc.position
            """
        ):
            pk_by_table.setdefault(r["TABLE_NAME"], []).append(r["COLUMN_NAME"])

        tables = [
            Table(
                name=r["TABLE_NAME"],
                engine="Oracle",
                row_estimate=int(r["NUM_ROWS"]) if r.get("NUM_ROWS") is not None else None,
                exact_row_count=source.count(r["TABLE_NAME"]) if exact_counts else None,
                columns=cols_by_table.get(r["TABLE_NAME"], []),
                primary_key=pk_by_table.get(r["TABLE_NAME"], []),
            )
            for r in selected
        ]
        return SchemaInventory(
            database=db, discovered_at=datetime.now(timezone.utc).isoformat(), origin="oracle_dictionary",
            source=src_info, tables=tables,
        )

    @staticmethod
    def _normalize_sql_type(raw_type: str) -> tuple[str, int | None, int | None, int | None]:
        t = (raw_type or "text").strip().lower()
        base_m = re.match(r"([a-z0-9_ ]+)", t)
        base = base_m.group(1).strip() if base_m else "text"
        if base.endswith(" unsigned"):
            base = base[: -len(" unsigned")].strip()
        aliases = {
            "int": "int", "integer": "int", "int4": "int", "int2": "smallint", "int8": "bigint",
            "tinyint": "tinyint", "smallint": "smallint", "mediumint": "mediumint", "bigint": "bigint",
            "serial": "serial", "bigserial": "bigserial", "smallserial": "smallserial",
            "double": "double", "double precision": "double", "float8": "double", "float": "float",
            "float4": "float", "real": "real", "decimal": "decimal", "numeric": "numeric", "number": "number",
            "money": "money", "smallmoney": "smallmoney",
            "varchar": "varchar", "character varying": "varchar", "nvarchar": "nvarchar",
            "varchar2": "varchar2", "nvarchar2": "nvarchar2", "char": "char", "character": "char",
            "nchar": "nchar", "bpchar": "char", "text": "text", "ntext": "ntext", "clob": "clob",
            "nclob": "nclob", "citext": "citext", "tinytext": "tinytext", "mediumtext": "mediumtext",
            "longtext": "longtext", "uuid": "uuid", "uniqueidentifier": "uniqueidentifier",
            "blob": "blob", "bytea": "bytea", "binary": "binary", "varbinary": "varbinary", "raw": "raw",
            "image": "image", "tinyblob": "tinyblob", "mediumblob": "mediumblob", "longblob": "longblob",
            "datetime": "datetime", "datetime2": "datetime2", "smalldatetime": "smalldatetime",
            "datetimeoffset": "datetimeoffset", "timestamp": "timestamp", "timestamptz": "timestamptz",
            "timestamp with time zone": "timestamptz", "timestamp without time zone": "datetime",
            "date": "date", "time": "time", "timetz": "timetz", "year": "year",
            "json": "json", "jsonb": "jsonb", "enum": "enum", "set": "set", "bit": "bit",
            "boolean": "boolean", "bool": "boolean", "xml": "xml", "inet": "inet", "cidr": "cidr",
            "macaddr": "macaddr", "interval": "interval",
        }
        norm = aliases.get(base, base.split()[0])
        char_len = num_p = num_s = None
        m = re.search(r"\((\d+)(?:\s*,\s*(\d+))?\)", t)
        if m:
            d1 = int(m.group(1))
            d2 = int(m.group(2)) if m.group(2) else None
            if norm in ("varchar", "nvarchar", "varchar2", "nvarchar2", "char", "nchar", "varbinary", "binary", "raw"):
                char_len = d1
            elif norm in ("decimal", "numeric", "number", "bit"):
                num_p = d1
                num_s = d2 or 0
        return norm, char_len, num_p, num_s

    # ------------------------------------------------------------------ offline DDL parser (Universal SQLGlot)
    def discover_from_ddl(
        self,
        ddl_text: str,
        database: str = "imported_ddl",
        dialect: str = "mysql",
    ) -> SchemaInventory:
        """Parse SQL DDL text from ANY major SQL dialect (MySQL, Postgres, SQLite, T-SQL, Oracle, BigQuery, Snowflake)."""
        dialect_map = {
            "auto": None,
            "mysql": "mysql",
            "mariadb": "mysql",
            "postgres": "postgres",
            "postgresql": "postgres",
            "sqlite": "sqlite",
            "tsql": "tsql",
            "mssql": "tsql",
            "sqlserver": "tsql",
            "oracle": "oracle",
            "bigquery": "bigquery",
            "snowflake": "snowflake",
            "duckdb": "duckdb",
        }
        read_dialect = dialect_map.get((dialect or "mysql").strip().lower(), "mysql")

        normalized = re.sub(
            r"(?<=\s)(?:POINT|LINESTRING|POLYGON|MULTIPOINT|MULTILINESTRING|MULTIPOLYGON|GEOMETRYCOLLECTION|GEOMCOLLECTION)(?=\s*(?:,|NOT\s+NULL|NULL|\)|DEFAULT|COMMENT))",
            "GEOMETRY",
            ddl_text,
            flags=re.IGNORECASE,
        )
        statements = sqlglot.parse(normalized, read=read_dialect)
        tables: list[Table] = []
        tables_by_name: dict[str, Table] = {}
        views: list[NamedObject] = []
        triggers: list[NamedObject] = []

        for stmt in statements:
            if stmt is None:
                continue
            if isinstance(stmt, exp.Create):
                kind = (stmt.args.get("kind") or "").upper()
                if kind == "VIEW":
                    vname = stmt.this.name if hasattr(stmt.this, "name") else str(stmt.this)
                    views.append(NamedObject(name=vname, type="view"))
                    continue
                if kind == "INDEX" and isinstance(stmt.this, exp.Index):
                    ix = stmt.this
                    tbl_expr = ix.args.get("table")
                    tname = tbl_expr.name if tbl_expr is not None else ""
                    target_tbl = tables_by_name.get(tname.lower())
                    if target_tbl is not None:
                        params = ix.args.get("params")
                        raw_cols = (params.args.get("columns") if params else None) or []
                        icols = [
                            IndexColumn(
                                name=self._ordered_col_name(c),
                                descending=isinstance(c, exp.Ordered) and bool(c.args.get("desc")),
                            )
                            for c in raw_cols
                            if self._ordered_col_name(c)
                        ]
                        if icols:
                            target_tbl.indexes.append(
                                Index(
                                    name=ix.name or f"idx_{target_tbl.name}_{len(target_tbl.indexes) + 1}",
                                    unique=bool(stmt.args.get("unique")),
                                    columns=icols,
                                )
                            )
                    continue
                if kind == "TABLE" and isinstance(stmt.this, exp.Schema):
                    tbl = self._parse_create_table(stmt, source_dialect=read_dialect or "mysql")
                    tables.append(tbl)
                    tables_by_name[tbl.name.lower()] = tbl
            elif isinstance(stmt, exp.Command):
                raw = stmt.sql(read_dialect or "mysql")
                m_trig = re.match(r"CREATE\s+(?:DEFINER=\S+\s+)?TRIGGER\s+`?\"?\[?(\w+)`?\"?\]?", raw, re.I)
                if m_trig:
                    triggers.append(NamedObject(name=m_trig.group(1), type="trigger"))

        return SchemaInventory(
            database=database,
            discovered_at=datetime.now(timezone.utc).isoformat(),
            origin=f"ddl_text:{read_dialect or 'auto'}",
            source=SourceInfo(version_comment=f"Offline DDL ({dialect})"),
            tables=tables,
            views=views,
            triggers=triggers,
        )

    def _parse_create_table(self, stmt: exp.Create, source_dialect: str = "mysql") -> Table:
        schema = stmt.this
        tname = schema.this.name
        columns: list[Column] = []
        pk: list[str] = []
        indexes: list[Index] = []
        fks: list[ForeignKey] = []
        checks: list[CheckConstraint] = []
        engine: str | None = None
        collation: str | None = None

        props = stmt.args.get("properties")
        if props:
            for p in props.expressions:
                if isinstance(p, exp.EngineProperty):
                    engine = p.name
                elif isinstance(p, exp.CollateProperty):
                    collation = p.name

        ordinal = 0
        for item in schema.expressions:
            if isinstance(item, exp.ColumnDef):
                ordinal += 1
                col = self._parse_column_def(item, ordinal, source_dialect=source_dialect)
                columns.append(col)
                for c in item.constraints:
                    if isinstance(c.kind, exp.PrimaryKeyColumnConstraint):
                        pk.append(col.name)
                    elif isinstance(c.kind, exp.UniqueColumnConstraint):
                        indexes.append(
                            Index(
                                name=f"uq_{tname}_{col.name}",
                                unique=True,
                                columns=[IndexColumn(name=col.name)],
                            )
                        )
                    elif isinstance(c.kind, exp.Reference):
                        ref_schema = c.kind.this
                        ref_table = ref_schema.this.name if hasattr(ref_schema, "this") else ref_schema.name
                        ref_cols = [rc.name for rc in getattr(ref_schema, "expressions", [])] or [col.name]
                        fks.append(
                            ForeignKey(
                                name=f"fk_{tname}_{col.name}",
                                columns=[col.name],
                                ref_table=ref_table,
                                ref_columns=ref_cols,
                            )
                        )
            elif isinstance(item, exp.PrimaryKey):
                pk = [self._ordered_col_name(e) for e in item.expressions]
            elif isinstance(item, exp.ForeignKey):
                fks.append(self._parse_fk(item, tname, len(fks) + 1))
            elif isinstance(item, exp.Constraint):
                cname = item.name
                for sub in item.expressions:
                    if isinstance(sub, exp.ForeignKey):
                        fks.append(self._parse_fk(sub, tname, len(fks) + 1, name=cname))
                    elif isinstance(sub, exp.CheckColumnConstraint):
                        checks.append(CheckConstraint(name=cname or f"chk_{tname}_{len(checks)+1}", clause=sub.this.sql("mysql")))
                    elif isinstance(sub, exp.UniqueColumnConstraint):
                        cols = [IndexColumn(name=self._ordered_col_name(e)) for e in sub.this.expressions]
                        indexes.append(Index(name=cname or f"uq_{tname}_{len(indexes)+1}", unique=True, columns=cols))
                    elif isinstance(sub, exp.PrimaryKey):
                        pk = [self._ordered_col_name(e) for e in sub.expressions]
            elif isinstance(item, exp.IndexColumnConstraint):
                idx_type = (item.args.get("index_type") or "BTREE").upper()
                cols = [IndexColumn(name=self._ordered_col_name(e), descending=isinstance(e, exp.Ordered) and bool(e.args.get("desc"))) for e in item.expressions]
                indexes.append(
                    Index(
                        name=item.name or f"idx_{tname}_{len(indexes)+1}",
                        unique=False,
                        index_type=idx_type,
                        columns=cols,
                    )
                )
            elif isinstance(item, exp.UniqueColumnConstraint):
                cols = [IndexColumn(name=self._ordered_col_name(e)) for e in item.this.expressions]
                indexes.append(
                    Index(
                        name=item.this.name or f"uq_{tname}_{len(indexes)+1}",
                        unique=True,
                        columns=cols,
                    )
                )
            elif isinstance(item, exp.CheckColumnConstraint):
                checks.append(CheckConstraint(name=f"chk_{tname}_{len(checks)+1}", clause=item.this.sql("mysql")))

        return Table(
            name=tname,
            engine=engine or "InnoDB",
            collation=collation,
            columns=columns,
            primary_key=pk,
            indexes=indexes,
            foreign_keys=fks,
            checks=checks,
        )

    def _parse_column_def(self, col_def: exp.ColumnDef, ordinal: int, source_dialect: str = "mysql") -> Column:
        kind = col_def.kind
        col_type_sql = kind.sql(source_dialect) if kind else "varchar(255)"
        col_type_l = col_type_sql.lower()
        is_unsigned = "unsigned" in col_type_l
        base_type, char_len, num_prec, num_scale = self._normalize_sql_type(col_type_l)
        if source_dialect == "mysql" and base_type == "boolean":
            base_type = "tinyint"

        nullable = True
        default: str | None = None
        is_auto = False
        extra_parts: list[str] = []
        gen_expr: str | None = None
        stored_gen = False
        collation: str | None = None

        for c in col_def.constraints:
            ck = c.kind
            if isinstance(ck, exp.NotNullColumnConstraint):
                nullable = bool(ck.args.get("allow_null", False))
            elif isinstance(ck, exp.PrimaryKeyColumnConstraint):
                nullable = False
            elif isinstance(ck, exp.AutoIncrementColumnConstraint):
                is_auto = True
                extra_parts.append("auto_increment")
            elif isinstance(ck, exp.DefaultColumnConstraint):
                default = ck.this.sql("mysql") if ck.this is not None else None
                if default and default.startswith("'") and default.endswith("'"):
                    default = default[1:-1]
            elif isinstance(ck, exp.OnUpdateColumnConstraint):
                extra_parts.append(f"on update {ck.this.sql('mysql')}")
            elif isinstance(ck, exp.GeneratedAsIdentityColumnConstraint):
                is_auto = True
            elif isinstance(ck, exp.ComputedColumnConstraint):
                gen_expr = ck.this.sql("mysql")
                stored_gen = bool(ck.args.get("persisted"))
                extra_parts.append("STORED GENERATED" if stored_gen else "VIRTUAL GENERATED")
            elif isinstance(ck, exp.CollateColumnConstraint):
                collation = ck.this.name

        return Column(
            name=col_def.name,
            ordinal=ordinal,
            data_type=base_type,
            column_type=col_type_sql,
            nullable=nullable,
            default=default,
            char_max_length=char_len,
            numeric_precision=num_prec,
            numeric_scale=num_scale,
            extra=" ".join(extra_parts),
            is_auto_increment=is_auto,
            is_unsigned=is_unsigned,
            generation_expression=gen_expr,
            is_stored_generated=stored_gen,
            collation=collation,
        )

    def _parse_fk(self, fk: exp.ForeignKey, table: str, seq: int, name: str | None = None) -> ForeignKey:
        ref = fk.args["reference"]
        ref_schema = ref.this
        ref_table = ref_schema.this.name
        ref_cols = [c.name for c in ref_schema.expressions]
        cols = [c.name for c in fk.expressions]
        on_delete = "NO ACTION"
        on_update = "NO ACTION"
        for opt in ref.args.get("options") or []:
            s = opt.sql("mysql").upper() if hasattr(opt, "sql") else str(opt).upper()
            if s.startswith("ON DELETE"):
                on_delete = s.replace("ON DELETE", "").strip()
            elif s.startswith("ON UPDATE"):
                on_update = s.replace("ON UPDATE", "").strip()
        return ForeignKey(
            name=name or f"fk_{table}_{seq}",
            columns=cols,
            ref_table=ref_table,
            ref_columns=ref_cols,
            on_delete=on_delete,
            on_update=on_update,
        )

    @staticmethod
    def _ordered_col_name(expr: exp.Expression) -> str:
        if isinstance(expr, exp.Ordered):
            return expr.this.name
        return expr.name
