"""Maps a discovered MySQL column to a Spanner type using rules/type_mappings.yaml."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from app.rules import limits, type_catalogue
from app.schemas.inventory import Column

DEFAULT_OPTIONS: dict[str, Any] = {
    "tinyint1_as_bool": False,
    "unsigned_bigint_as_numeric": False,
}


@dataclass
class MappedType:
    base: str | None  # INT64, NUMERIC, FLOAT64, STRING, BYTES, DATE, TIMESTAMP, JSON, BOOL
    ddl: str | None  # e.g. STRING(255)
    classification: str
    conversion: str  # converter key used by bulk loader / validator
    notes: list[str] = field(default_factory=list)
    rule_ids: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "base": self.base, "ddl": self.ddl, "classification": self.classification,
            "conversion": self.conversion, "notes": self.notes, "rule_ids": self.rule_ids,
        }


_BASE_CONVERSION = {
    "INT64": "int", "NUMERIC": "numeric", "FLOAT64": "float", "STRING": "string", "BYTES": "bytes",
    "DATE": "date", "TIMESTAMP": "timestamp", "JSON": "json", "BOOL": "bool",
}


def _len(n: int | None, max_len: int) -> str:
    if n is None or n <= 0 or n > max_len:
        return "MAX"
    return str(n)


def _bit_width(col: Column) -> int:
    if col.numeric_precision:
        return int(col.numeric_precision)
    m = re.search(r"bit\((\d+)\)", col.column_type.lower())
    return int(m.group(1)) if m else 1


def map_column(col: Column, options: dict[str, Any] | None = None) -> MappedType:
    opts = {**DEFAULT_OPTIONS, **(options or {})}
    lim = limits()
    dt = col.data_type.lower()
    entry = type_catalogue()["types"].get(dt)
    if entry is None:
        return MappedType(None, None, "unsupported", "none", [f"Unknown MySQL type '{col.column_type}'."], ["TYPE_UNSUPPORTED"])
    if entry.get("target") is None:
        return MappedType(None, None, "unsupported", "none", [f"{dt.upper()} has no Spanner equivalent."], ["TYPE_UNSUPPORTED"])

    base: str = entry["target"]
    cls: str = entry.get("class", "supported")
    notes: list[str] = [entry["note"]] if entry.get("note") else []
    rules: list[str] = []
    conversion = _BASE_CONVERSION[base]
    ddl: str = base

    if dt == "bit":
        width = _bit_width(col)
        if width == 1:
            base, ddl, conversion = "BOOL", "BOOL", "bit_bool"
        else:
            base, ddl, conversion = "BYTES", f"BYTES({(width + 7) // 8})", "bytes"
    elif dt == "tinyint" and opts["tinyint1_as_bool"] and re.match(r"tinyint\(1\)", col.column_type.lower()):
        base, ddl, conversion, cls = "BOOL", "BOOL", "bool", "convertible"
        notes.append("TINYINT(1) mapped to BOOL (option tinyint1_as_bool).")
    elif dt == "bigint" and col.is_unsigned:
        if opts["unsigned_bigint_as_numeric"]:
            base, ddl, conversion, cls = "NUMERIC", "NUMERIC", "numeric", "convertible"
            notes.append("BIGINT UNSIGNED mapped to NUMERIC (option unsigned_bigint_as_numeric).")
        else:
            cls = entry.get("unsigned_class", "warning")
            notes.append(entry.get("unsigned_note", ""))
            rules.append("UNSIGNED_BIGINT_RANGE")
    elif base == "NUMERIC":
        p = col.numeric_precision or 10
        s = col.numeric_scale or 0
        if s > lim["numeric_max_scale"] or (p - s) > lim["numeric_max_integer_digits"]:
            base, ddl, conversion, cls = "STRING", f"STRING({p + 2})", "decimal_string", "warning"
            notes.append(f"DECIMAL({p},{s}) exceeds NUMERIC (29,9); stored losslessly as STRING.")
            rules.append("DECIMAL_PRECISION_EXCEEDED")
    elif dt == "enum":
        values = col.enum_values()
        width = max((len(v) for v in values), default=1)
        ddl = f"STRING({max(width, 1)})"
        conversion = "enum"
    elif dt == "set":
        ddl, conversion = "STRING(MAX)", "set"
    elif dt == "time":
        ddl, conversion = f"STRING({entry.get('length', 20)})", "time"
    elif dt == "year":
        conversion = "int"
    elif base == "STRING":
        if entry.get("sized"):
            ddl = f"STRING({_len(col.char_max_length, lim['string_max_chars'])})"
        else:
            ln = entry.get("length")
            ddl = f"STRING({ln})" if ln not in (None, "MAX") else "STRING(MAX)"
    elif base == "BYTES":
        if entry.get("sized"):
            ddl = f"BYTES({_len(col.char_max_length, lim['bytes_max'])})"
        else:
            ln = entry.get("length")
            ddl = f"BYTES({ln})" if ln not in (None, "MAX") else "BYTES(MAX)"

    if dt in ("datetime", "datetime2", "smalldatetime", "timestamp without time zone"):
        rules.append("DATETIME_TIMEZONE")
    elif cls == "convertible" and not rules:
        rules.append("TYPE_CONVERTIBLE")
    elif cls == "warning" and not rules:
        rules.append("TYPE_LIMIT_WARNING")

    return MappedType(base, ddl, cls, conversion, [n for n in notes if n], rules)
