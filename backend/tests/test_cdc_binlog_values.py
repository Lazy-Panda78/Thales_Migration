"""Binlog values must equal what a SELECT returns. The real-database version is in tests/integration."""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.agents.cdc_binlog_values import complete_metadata, load_columns, normalize_values
from app.agents.cdc_transactions import CdcConsistencyError


def columns(*specs):
    return load_columns([("t", f"c{i}", dt, ct, cs, octets) for i, (dt, ct, cs, octets) in enumerate(specs)])["t"]


def bare():
    return SimpleNamespace(name=None, character_set_name=None, unsigned=False, enum_values=None, set_values=None)


def test_minimal_metadata_is_completed_from_the_schema():
    known = columns(
        ("int", b"int unsigned", None, None),
        ("enum", "enum('a unsigned','it''s')", "utf8mb4", 32),
        ("set", "set('x','y')", "utf8mb4", 12),
        ("varbinary", "varbinary(9)", None, 9),
        ("varchar", "varchar(9)", "latin1", 9),
    )
    cols = [bare() for _ in known]
    complete_metadata("t", cols, known)
    assert [c.name for c in cols] == ["c0", "c1", "c2", "c3", "c4"]
    assert [c.unsigned for c in cols] == [True, False, False, False, False]
    assert cols[1].enum_values == ["", "a unsigned", "it's"] and cols[2].set_values == ["x", "y"]
    assert (cols[3].character_set_name, cols[4].character_set_name) == ("binary", "latin1")


def test_full_metadata_is_left_alone():
    known = columns(("int", "int unsigned", None, None))
    col = SimpleNamespace(name="original", unsigned=False)
    complete_metadata("t", [col], known)
    assert (col.name, col.unsigned) == ("original", False)


def test_changed_column_count_is_refused():
    with pytest.raises(CdcConsistencyError, match="Schema changes"):
        complete_metadata("t", [bare(), bare()], columns(("int", "int", None, None)))


@pytest.mark.parametrize(
    ("spec", "raw", "expected"),
    [
        (("binary", "binary(4)", None, 4), b"\x01", b"\x01\x00\x00\x00"),
        (("set", "set('z','y','x')", "utf8mb4", 20), {"x", "z"}, "z,x"),
        (("bit", "bit(12)", None, None), "101000000001", b"\x0a\x01"),
        (("float", "float", None, None), 0.10000000149011612, 0.1),
        (("json", "json", None, None), {b"k": [1, b"\xc3\xa9", None, Decimal("1.5")]}, '{"k": [1, "é", null, 1.5]}'),
        (("json", "json", None, None), b"plain", '"plain"'),
        (("int", "int", None, None), 7, 7),
        (("json", "json", None, None), None, None),
    ],
)
def test_values_match_select(spec, raw, expected):
    assert normalize_values({"c0": raw}, {}, columns(spec)) == {"c0": expected}


def test_empty_set_is_not_null():
    known = columns(("set", "set('x')", "utf8mb4", 4))
    assert normalize_values({"c0": None}, {"c0": "empty set"}, known) == {"c0": ""}
    assert normalize_values({"c0": None}, {"c0": "null"}, known) == {"c0": None}
