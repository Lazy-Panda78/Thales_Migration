"""Structured, versionable schema inventory (output of the Schema Discovery Agent / DDL parser)."""
from __future__ import annotations

import hashlib
import json
from typing import Any

from pydantic import BaseModel, Field

STRING_TYPES = {"char", "varchar", "tinytext", "text", "mediumtext", "longtext"}
INT_TYPES = {"tinyint", "smallint", "mediumint", "int", "integer", "bigint"}
DECIMAL_TYPES = {"decimal", "numeric", "dec", "fixed"}
FLOAT_TYPES = {"float", "double", "real", "double precision"}
BINARY_TYPES = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}
TEMPORAL_TYPES = {"date", "datetime", "timestamp", "time", "year"}
SPATIAL_TYPES = {
    "geometry", "point", "linestring", "polygon", "multipoint",
    "multilinestring", "multipolygon", "geometrycollection", "geomcollection",
}


class Column(BaseModel):
    name: str
    ordinal: int
    data_type: str  # lower-case base type, e.g. "varchar"
    column_type: str  # full type, e.g. "varchar(255)", "int unsigned", "enum('a','b')"
    nullable: bool = True
    default: str | None = None
    default_is_expression: bool = False
    char_max_length: int | None = None
    numeric_precision: int | None = None
    numeric_scale: int | None = None
    datetime_precision: int | None = None
    extra: str = ""
    is_auto_increment: bool = False
    is_unsigned: bool = False
    generation_expression: str | None = None
    is_stored_generated: bool = False
    charset: str | None = None
    collation: str | None = None
    comment: str | None = None

    @property
    def on_update_current_timestamp(self) -> bool:
        return "on update" in (self.extra or "").lower()

    def enum_values(self) -> list[str]:
        return parse_enum_values(self.column_type)


class IndexColumn(BaseModel):
    name: str | None  # None for functional/expression key parts
    sub_part: int | None = None
    descending: bool = False
    expression: str | None = None


class Index(BaseModel):
    name: str
    unique: bool = False
    is_primary: bool = False
    index_type: str = "BTREE"  # BTREE | HASH | FULLTEXT | SPATIAL
    columns: list[IndexColumn] = Field(default_factory=list)

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns if c.name]


class ForeignKey(BaseModel):
    name: str
    columns: list[str]
    ref_table: str
    ref_columns: list[str]
    on_delete: str = "NO ACTION"
    on_update: str = "NO ACTION"


class CheckConstraint(BaseModel):
    name: str
    clause: str


class Table(BaseModel):
    name: str
    engine: str | None = None
    row_estimate: int | None = None
    exact_row_count: int | None = None
    data_length: int | None = None
    index_length: int | None = None
    auto_increment: int | None = None
    collation: str | None = None
    comment: str | None = None
    columns: list[Column] = Field(default_factory=list)
    primary_key: list[str] = Field(default_factory=list)
    indexes: list[Index] = Field(default_factory=list)
    foreign_keys: list[ForeignKey] = Field(default_factory=list)
    checks: list[CheckConstraint] = Field(default_factory=list)

    def column(self, name: str) -> Column | None:
        for c in self.columns:
            if c.name.lower() == name.lower():
                return c
        return None

    @property
    def row_count(self) -> int | None:
        return self.exact_row_count if self.exact_row_count is not None else self.row_estimate


class NamedObject(BaseModel):
    name: str
    type: str
    table: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)


class SourceInfo(BaseModel):
    version: str | None = None
    version_comment: str | None = None
    character_set: str | None = None
    time_zone: str | None = None
    binlog: dict[str, Any] = Field(default_factory=dict)
    binlog_position: dict[str, Any] | None = None


class SchemaInventory(BaseModel):
    database: str
    discovered_at: str | None = None
    origin: str = "information_schema"  # information_schema | ddl_text
    source: SourceInfo = Field(default_factory=SourceInfo)
    tables: list[Table] = Field(default_factory=list)
    views: list[NamedObject] = Field(default_factory=list)
    triggers: list[NamedObject] = Field(default_factory=list)
    routines: list[NamedObject] = Field(default_factory=list)
    events: list[NamedObject] = Field(default_factory=list)

    def table(self, name: str) -> Table | None:
        for t in self.tables:
            if t.name.lower() == name.lower():
                return t
        return None

    def structural_checksum(self) -> str:
        """Checksum over structure only (ignores volatile values such as row estimates/timestamps)."""
        payload = []
        for t in sorted(self.tables, key=lambda x: x.name):
            d = t.model_dump(exclude={"row_estimate", "exact_row_count", "data_length", "index_length", "auto_increment"})
            payload.append(d)
        payload.append({"views": [v.name for v in self.views], "triggers": [t.name for t in self.triggers]})
        return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def parse_enum_values(column_type: str) -> list[str]:
    """Parse "enum('a','b''c')" / "set('x','y')" into ['a', "b'c"]."""
    ct = column_type.strip()
    start = ct.find("(")
    end = ct.rfind(")")
    if start < 0 or end < 0:
        return []
    body = ct[start + 1 : end]
    values: list[str] = []
    i, n = 0, len(body)
    while i < n:
        if body[i] == "'":
            i += 1
            buf = []
            while i < n:
                ch = body[i]
                if ch == "'" and i + 1 < n and body[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                if ch == "\\" and i + 1 < n:
                    buf.append(body[i + 1])
                    i += 2
                    continue
                if ch == "'":
                    i += 1
                    break
                buf.append(ch)
                i += 1
            values.append("".join(buf))
        else:
            i += 1
    return values


def topological_table_order(inventory: SchemaInventory) -> list[list[str]]:
    """Return tables grouped in FK dependency levels (parents first). Cycles/self references are tolerated."""
    names = {t.name for t in inventory.tables}
    deps: dict[str, set[str]] = {t.name: set() for t in inventory.tables}
    for t in inventory.tables:
        for fk in t.foreign_keys:
            if fk.ref_table in names and fk.ref_table != t.name:
                deps[t.name].add(fk.ref_table)
    levels: list[list[str]] = []
    remaining = dict(deps)
    while remaining:
        ready = sorted(n for n, d in remaining.items() if not (d & remaining.keys()))
        if not ready:  # cycle: break deterministically
            ready = [sorted(remaining)[0]]
        levels.append(ready)
        for n in ready:
            remaining.pop(n)
    return levels
