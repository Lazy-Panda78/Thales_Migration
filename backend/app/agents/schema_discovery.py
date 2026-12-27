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

    # ------------------------------------------------------------------ offline DDL parser (SQLGlot)
    def discover_from_ddl(self, ddl_text: str, database: str = "imported_ddl") -> SchemaInventory:
        """Parse MySQL DDL text into a SchemaInventory without needing a live MySQL connection."""
        # SQLGlot's MySQL parser recognizes GEOMETRY but rejects bare spatial subtype tokens like POINT/POLYGON
        normalized = re.sub(
            r"(?<=\s)(?:POINT|LINESTRING|POLYGON|MULTIPOINT|MULTILINESTRING|MULTIPOLYGON|GEOMETRYCOLLECTION|GEOMCOLLECTION)(?=\s*(?:,|NOT\s+NULL|NULL|\)|DEFAULT|COMMENT))",
            "GEOMETRY",
            ddl_text,
            flags=re.IGNORECASE,
        )
        statements = sqlglot.parse(normalized, read="mysql")
        tables: list[Table] = []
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
                if kind == "TABLE" and isinstance(stmt.this, exp.Schema):
                    tables.append(self._parse_create_table(stmt))
            elif isinstance(stmt, exp.Command):
                raw = stmt.sql("mysql")
                m_trig = re.match(r"CREATE\s+(?:DEFINER=\S+\s+)?TRIGGER\s+`?(\w+)`?", raw, re.I)
                if m_trig:
                    triggers.append(NamedObject(name=m_trig.group(1), type="trigger"))

        return SchemaInventory(
            database=database,
            discovered_at=datetime.now(timezone.utc).isoformat(),
            origin="ddl_text",
            source=SourceInfo(),
            tables=tables,
            views=views,
            triggers=triggers,
        )

    def _parse_create_table(self, stmt: exp.Create) -> Table:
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
                col = self._parse_column_def(item, ordinal)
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

    def _parse_column_def(self, col_def: exp.ColumnDef, ordinal: int) -> Column:
        kind = col_def.kind
        col_type_sql = kind.sql("mysql") if kind else "varchar(255)"
        col_type_l = col_type_sql.lower()
        base = re.match(r"([a-z ]+)", col_type_l)
        base_type = (base.group(1).strip() if base else "varchar")
        is_unsigned = "unsigned" in col_type_l
        if base_type.endswith(" unsigned"):
            base_type = base_type[: -len(" unsigned")].strip()
        # normalize SQLGlot aliases back to MySQL INFORMATION_SCHEMA names
        aliases = {
            "int": "int", "integer": "int", "tinyint": "tinyint", "smallint": "smallint",
            "mediumint": "mediumint", "bigint": "bigint", "double": "double",
            "double precision": "double", "float": "float", "decimal": "decimal",
            "numeric": "decimal", "varchar": "varchar", "char": "char", "text": "text",
            "tinytext": "tinytext", "mediumtext": "mediumtext", "longtext": "longtext",
            "blob": "blob", "tinyblob": "tinyblob", "mediumblob": "mediumblob",
            "longblob": "longblob", "binary": "binary", "varbinary": "varbinary",
            "datetime": "datetime", "timestamp": "timestamp", "date": "date",
            "time": "time", "year": "year", "json": "json", "enum": "enum",
            "set": "set", "bit": "bit", "boolean": "tinyint", "bool": "tinyint",
        }
        base_type = aliases.get(base_type, base_type.split()[0])

        char_len: int | None = None
        num_prec: int | None = None
        num_scale: int | None = None
        m_dims = re.search(r"\((\d+)(?:\s*,\s*(\d+))?\)", col_type_l)
        if m_dims:
            d1 = int(m_dims.group(1))
            d2 = int(m_dims.group(2)) if m_dims.group(2) else None
            if base_type in ("varchar", "char", "varbinary", "binary"):
                char_len = d1
            elif base_type in ("decimal", "numeric", "bit"):
                num_prec = d1
                num_scale = d2 or 0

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
