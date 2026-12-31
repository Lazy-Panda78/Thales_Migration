"""Makes binlog row values identical to what the bulk loader reads with a SELECT.

With MySQL's default ``binlog_row_metadata=MINIMAL`` the binlog carries no column names, character sets or ENUM/SET
labels, and the client library then returns ENUM and SET as NULL, large unsigned integers as negative numbers, and fails
on binary data. The missing facts are read once from INFORMATION_SCHEMA. A few types also differ in FULL mode (BINARY
padding, BIT, FLOAT, JSON), which would make a correctly replicated row fail validation.
"""
from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from app.agents.cdc_transactions import CdcConsistencyError
from app.schemas.inventory import parse_enum_values

COLUMN_INFO_SQL = (
    "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME, CHARACTER_OCTET_LENGTH "
    "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION"
)
_BINARY_TYPES = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}


@dataclass(frozen=True)
class BinlogColumn:
    name: str
    charset: str | None
    labels: tuple[str, ...]  # ENUM or SET members in declaration order
    data_type: str
    unsigned: bool
    normalize: Callable[[Any], Any] | None


def load_columns(rows: Iterable[tuple[Any, ...]]) -> dict[str, list[BinlogColumn]]:
    """Group ``COLUMN_INFO_SQL`` rows by table."""
    out: dict[str, list[BinlogColumn]] = {}
    for table, name, data_type, column_type, charset, octets in rows:
        kind = str(data_type).lower()
        ctype = column_type.decode() if isinstance(column_type, bytes) else str(column_type)
        labels = tuple(parse_enum_values(ctype)) if kind in ("enum", "set") else ()
        out.setdefault(table, []).append(
            BinlogColumn(
                name=name,
                charset="binary" if kind in _BINARY_TYPES else charset,
                labels=labels,
                data_type=kind,
                unsigned=not labels and " unsigned" in ctype.lower(),
                normalize=_normalizer(kind, labels, int(octets or 0)),
            )
        )
    return out


def complete_metadata(table: str, columns: list[Any], known: list[BinlogColumn]) -> None:
    """Fill the library's column objects before it decodes the rows. Only MINIMAL events lack this information."""
    if len(columns) != len(known):
        raise CdcConsistencyError(
            f"Table '{table}' has {len(known)} columns now but {len(columns)} in the binlog. Schema changes during CDC "
            "are not supported."
        )
    for col, info in zip(columns, known):
        if col.name:  # FULL metadata describes the row as it was written
            continue
        col.name = info.name
        col.character_set_name = info.charset
        col.unsigned = info.unsigned
        if info.data_type == "enum":
            col.enum_values = ["", *info.labels]
        elif info.data_type == "set":
            col.set_values = list(info.labels)


def normalize_values(values: dict[str, Any], none_sources: dict[str, str], known: list[BinlogColumn]) -> dict[str, Any]:
    for info in known:
        if info.normalize is None or info.name not in values:
            continue
        value = values[info.name]
        if value is not None:
            values[info.name] = info.normalize(value)
        elif none_sources.get(info.name) == "empty set":
            values[info.name] = ""
    return values


def _normalizer(kind: str, labels: tuple[str, ...], octets: int) -> Callable[[Any], Any] | None:
    if kind == "binary":  # the binlog drops trailing zero bytes of fixed-length values
        return lambda v: v.ljust(octets, b"\0") if isinstance(v, bytes) else v
    if kind == "set":  # SELECT lists members in declaration order
        return lambda v: ",".join(m for m in labels if m in v) if isinstance(v, (set, frozenset)) else v
    if kind == "bit":  # the library returns the digits as text
        return lambda v: int(v, 2).to_bytes((len(v) + 7) // 8, "big") if isinstance(v, str) else v
    if kind == "float":  # MySQL prints single precision with six significant digits
        return lambda v: float(f"{v:.6g}") if isinstance(v, float) else v
    if kind == "json":
        return lambda v: json.dumps(_json_text(v), ensure_ascii=False, default=_json_scalar)
    return None


def _json_text(v: Any) -> Any:
    if isinstance(v, bytes):
        return v.decode("utf-8")
    if isinstance(v, dict):
        return {_json_text(k): _json_text(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_json_text(x) for x in v]
    return v


def _json_scalar(v: Any) -> Any:
    return float(v) if isinstance(v, Decimal) else str(v)
