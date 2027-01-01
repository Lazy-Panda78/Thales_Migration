"""Finds differences between the source tables and the schema that was approved for this migration."""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from app.connectors.base import SourceAdapter

_COLUMNS_SQL = (
    "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, ORDINAL_POSITION "
    "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION"
)


@dataclass
class TableDrift:
    table: str
    added: list[str] = field(default_factory=list)
    changes: list[str] = field(default_factory=list)  # anything that needs a reload

    @property
    def kind(self) -> str:
        return "schema_changed" if self.changes else "column_added"

    @property
    def action(self) -> str:
        return "reload" if self.changes else "approve_ddl"

    @property
    def detail(self) -> str:
        parts = list(self.changes)
        if self.added:
            parts.append(f"new column(s): {', '.join(self.added)}")
        return "; ".join(parts)


def ignored_columns(ddl_artifact: dict[str, Any]) -> set[tuple[str, str]]:
    """Columns that the approved schema deliberately leaves out, as (table, column)."""
    out = set()
    for item in ddl_artifact.get("skipped") or []:
        if item.get("kind") == "column" and "." in str(item.get("object")):
            table, column = item["object"].split(".", 1)
            out.add((table, column))
    return out


def find_drift(source: SourceAdapter, ddl_artifact: dict[str, Any], tables: Iterable[str]) -> dict[str, TableDrift]:
    current: dict[str, list[dict[str, Any]]] = {}
    for row in source.query(_COLUMNS_SQL, (source.database,)):
        current.setdefault(str(row["TABLE_NAME"]), []).append(row)
    ignored = ignored_columns(ddl_artifact)
    out: dict[str, TableDrift] = {}
    for table in tables:
        mapping = ddl_artifact["table_mappings"][table]
        drift = _compare(table, mapping["columns"], current.get(table, []), ignored)
        if drift.added or drift.changes:
            out[table] = drift
    return out


def _compare(
    table: str, approved: Sequence[dict[str, Any]], current: Sequence[dict[str, Any]], ignored: set[tuple[str, str]]
) -> TableDrift:
    drift = TableDrift(table)
    if not current:
        drift.changes.append("table no longer exists")
        return drift
    now = {str(r["COLUMN_NAME"]): r for r in current if (table, str(r["COLUMN_NAME"])) not in ignored}
    known = [c["name"] for c in approved]
    for col in approved:
        row = now.get(col["name"])
        if row is None:
            drift.changes.append(f"column {col['name']} is gone")
        elif _text(row["COLUMN_TYPE"]) != _text(col.get("source_type")):
            drift.changes.append(f"column {col['name']} changed from {col.get('source_type')} to {row['COLUMN_TYPE']}")
    order = list(now)
    kept = [c for c in order if c in known]
    if kept != [c for c in known if c in now]:
        drift.changes.append("columns were reordered")
    for name in order:
        if name in known:
            continue
        row = now[name]
        drift.added.append(name)
        if order.index(name) < len(kept):
            drift.changes.append(f"column {name} was added before existing columns")
        elif str(row["IS_NULLABLE"]).upper() != "YES" or row["COLUMN_DEFAULT"] is not None:
            # Existing source rows received a value without any change event.
            drift.changes.append(f"column {name} has a value in existing rows")
    return drift


def _text(v: Any) -> str:
    return (v.decode() if isinstance(v, bytes) else str(v)).lower()
