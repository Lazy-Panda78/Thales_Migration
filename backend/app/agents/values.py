"""Value conversion (MySQL -> Spanner client representation) and canonicalisation for hashing/comparison.

The same converter is used by the Bulk Migration Agent (write path) and the Validation Agent (source side of the
comparison), so intentional transformations (TIME -> STRING, BIT(1) -> BOOL, DATETIME -> UTC TIMESTAMP ...)
compare equal, while real data differences do not.
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import json
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable

INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1
NULL_TOKEN = "\\N"
FIELD_SEP = "\x1f"


class ConversionError(ValueError):
    """Permanent, row-level conversion failure (row is isolated, never retried)."""


def _format_timedelta(td: timedelta) -> str:
    total_us = td.days * 86_400_000_000 + td.seconds * 1_000_000 + td.microseconds
    sign = "-" if total_us < 0 else ""
    total_us = abs(total_us)
    hours, rem = divmod(total_us, 3_600_000_000)
    minutes, rem = divmod(rem, 60_000_000)
    seconds, micros = divmod(rem, 1_000_000)
    out = f"{sign}{hours:02d}:{minutes:02d}:{seconds:02d}"
    if micros:
        out += f".{micros:06d}"
    return out


def _is_zero_date(v: Any) -> bool:
    return isinstance(v, str) and v.startswith("0000-00-00")


def _to_int(v: Any) -> int:
    if isinstance(v, bytes):
        v = int.from_bytes(v, "big")
    if isinstance(v, bool):
        v = int(v)
    if isinstance(v, (Decimal, float)) and v != int(v):
        raise ConversionError("non-integral value for INT64")
    iv = int(v)
    if iv < INT64_MIN or iv > INT64_MAX:
        raise ConversionError("value out of INT64 range")
    return iv


def _to_numeric(v: Any) -> Decimal:
    try:
        d = v if isinstance(v, Decimal) else Decimal(str(v))
    except InvalidOperation as exc:
        raise ConversionError("invalid NUMERIC") from exc
    if d.is_nan() or d.is_infinite():
        raise ConversionError("NaN/Infinity not allowed in NUMERIC")
    sign, digits, exp = d.as_tuple()
    if isinstance(exp, int) and exp < -9:
        q = d.quantize(Decimal("1e-9"))
        if q != d:
            raise ConversionError("NUMERIC scale > 9")
        d = q
    int_digits = len(digits) + exp if isinstance(exp, int) else len(digits)
    if int_digits > 29:
        raise ConversionError("NUMERIC precision exceeded")
    return d


def _to_string(v: Any) -> str:
    if isinstance(v, memoryview):
        v = v.tobytes()
    if isinstance(v, (bytes, bytearray)):
        try:
            return bytes(v).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ConversionError("invalid UTF-8 in STRING column") from exc
    if isinstance(v, timedelta):
        return _format_timedelta(v)
    if isinstance(v, (set, frozenset)):
        return ",".join(sorted(v))
    return str(v)


def _to_timestamp(v: Any) -> datetime | None:
    if _is_zero_date(v):
        return None
    if isinstance(v, str):
        v = datetime.fromisoformat(v)
    if isinstance(v, datetime):
        return v.replace(tzinfo=timezone.utc) if v.tzinfo is None else v.astimezone(timezone.utc)
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day, tzinfo=timezone.utc)
    raise ConversionError(f"cannot convert {type(v).__name__} to TIMESTAMP")


def _to_date(v: Any) -> date | None:
    if _is_zero_date(v):
        return None
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    if isinstance(v, str):
        return date.fromisoformat(v)
    raise ConversionError(f"cannot convert {type(v).__name__} to DATE")


def _to_bytes(v: Any) -> bytes:
    if isinstance(v, memoryview):
        v = v.tobytes()
    if isinstance(v, str):
        v = v.encode("utf-8")
    # google-cloud-spanner expects BYTES values base64-encoded
    return base64.b64encode(bytes(v))


def _to_json(v: Any) -> str:
    if isinstance(v, memoryview):
        v = v.tobytes()
    if isinstance(v, (bytes, bytearray)):
        v = bytes(v).decode("utf-8")
    if isinstance(v, str):
        try:
            json.loads(v)
        except ValueError as exc:
            raise ConversionError("invalid JSON") from exc
        return v
    return json.dumps(v, default=str)


def _to_bool(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, memoryview):
        v = v.tobytes()
    if isinstance(v, (bytes, bytearray)):
        return any(bytes(v))
    if isinstance(v, str):
        low = v.strip().lower()
        if low in ("true", "t", "yes", "y", "1"):
            return True
        if low in ("false", "f", "no", "n", "0", ""):
            return False
    return bool(int(v))


def _time_to_string(v: Any) -> str:
    if isinstance(v, timedelta):
        return _format_timedelta(v)
    if isinstance(v, time):
        return v.isoformat()
    return str(v)


def _decimal_string(v: Any) -> str:
    d = v if isinstance(v, Decimal) else Decimal(str(v))
    return format(d, "f")


_CONVERTERS: dict[str, Callable[[Any], Any]] = {
    "int": _to_int,
    "numeric": _to_numeric,
    "float": float,
    "string": _to_string,
    "enum": _to_string,
    "set": _to_string,
    "time": _time_to_string,
    "decimal_string": _decimal_string,
    "bytes": _to_bytes,
    "date": _to_date,
    "timestamp": _to_timestamp,
    "json": _to_json,
    "bool": _to_bool,
    "bit_bool": _to_bool,
}


def make_converter(conversion: str, nullable: bool = True, column: str = "") -> Callable[[Any], Any]:
    fn = _CONVERTERS.get(conversion)
    if fn is None:
        raise ValueError(f"no converter for '{conversion}'")

    def convert(v: Any) -> Any:
        if v is None:
            if not nullable:
                raise ConversionError(f"NULL in NOT NULL column {column}")
            return None
        out = fn(v)
        if out is None and not nullable:
            raise ConversionError(f"zero/invalid date in NOT NULL column {column}")
        return out

    return convert


# ---------------------------------------------------------------------------------------- canonicalisation
def _canon_decimal(v: Any) -> str:
    d = v if isinstance(v, Decimal) else Decimal(str(v))
    if d == 0:
        return "0"
    return format(d.normalize(), "f")


def _canon_bytes(v: Any) -> str:
    """Canonical form is base64 text. Values from our converter / the Spanner client are already base64."""
    if isinstance(v, str):
        v = v.encode("ascii")
    b = bytes(v)
    try:
        base64.b64decode(b, validate=True)
        return b.decode("ascii")
    except (binascii.Error, ValueError, UnicodeDecodeError):
        return base64.b64encode(b).decode("ascii")


def _canon_json(v: Any) -> str:
    if hasattr(v, "serialize"):
        v = v.serialize()
    if isinstance(v, (bytes, bytearray)):
        v = bytes(v).decode("utf-8")
    parsed = json.loads(v) if isinstance(v, str) else v
    return json.dumps(parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _canon_ts(v: Any) -> str:
    if isinstance(v, str):
        v = datetime.fromisoformat(v.replace("Z", "+00:00"))
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day).strftime("%Y-%m-%dT%H:%M:%S.%f")
    return str(v)


def canonical(value: Any, base: str | None) -> str:
    if value is None:
        return NULL_TOKEN
    if base == "BOOL":
        return "1" if value else "0"
    if base == "INT64":
        return str(int(value))
    if base == "NUMERIC":
        return _canon_decimal(value)
    if base == "FLOAT64":
        return format(float(value), ".15g")
    if base == "BYTES":
        return _canon_bytes(value)
    if base == "DATE":
        return value.isoformat()[:10] if hasattr(value, "isoformat") else str(value)
    if base == "TIMESTAMP":
        return _canon_ts(value)
    if base == "JSON":
        return _canon_json(value)
    return str(value)


def row_digest(canon_values: list[str]) -> bytes:
    return hashlib.sha256(FIELD_SEP.join(canon_values).encode("utf-8")).digest()


def digest_to_u64(d: bytes) -> int:
    return int.from_bytes(d[:8], "big")


def values_equal(a: Any, b: Any, base: str | None, float_rel_tol: float = 1e-9) -> bool:
    """Comparison used for aggregate results."""
    if a is None or b is None:
        return a is None and b is None
    if base == "FLOAT64" or isinstance(a, float) or isinstance(b, float):
        fa, fb = float(a), float(b)
        if fa == fb:
            return True
        return abs(fa - fb) <= float_rel_tol * max(abs(fa), abs(fb), 1.0)
    if base in ("INT64", "NUMERIC") or isinstance(a, (int, Decimal)) and isinstance(b, (int, Decimal)):
        try:
            return Decimal(str(a)) == Decimal(str(b))
        except InvalidOperation:
            return False
    if base == "TIMESTAMP" or isinstance(a, datetime) or isinstance(b, datetime):
        return _canon_ts(a) == _canon_ts(b)
    if base == "DATE":
        return canonical(a, "DATE") == canonical(b, "DATE")
    return str(a) == str(b)


def jsonable(v: Any) -> Any:
    """Make values JSON-serialisable for checkpoints / reports."""
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, (datetime, date, time)):
        return v.isoformat()
    if isinstance(v, timedelta):
        return _format_timedelta(v)
    if isinstance(v, (bytes, bytearray)):
        return {"__b64__": base64.b64encode(bytes(v)).decode("ascii")}
    if isinstance(v, (list, tuple)):
        return [jsonable(x) for x in v]
    return str(v)


def from_jsonable(v: Any) -> Any:
    if isinstance(v, dict) and "__b64__" in v:
        return base64.b64decode(v["__b64__"])
    if isinstance(v, list):
        return [from_jsonable(x) for x in v]
    return v
