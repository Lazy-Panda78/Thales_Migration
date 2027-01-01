"""Decoding of change files, first of all of files that Datastream itself wrote."""
from __future__ import annotations

import io
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from app.agents.cdc_events import ChangeFile, row_digest, select_form, source_order
from app.agents.cdc_transactions import CdcConsistencyError

FIXTURES = Path(__file__).parent / "fixtures" / "datastream"


def read(name):
    with (FIXTURES / name).open("rb") as fh:
        f = ChangeFile(fh)
        return f, list(f)


def test_real_primary_key_update_is_a_delete_and_an_insert_at_one_position():
    _, (old, new) = read("my_table-simpleTest-pk-update.avro")
    assert (old.change_type, old.is_delete, old.payload["id"]) == ("UPDATE-DELETE", True, 1)
    assert (new.change_type, new.is_delete, new.payload["id"]) == ("UPDATE-INSERT", False, 10)
    assert old.order == new.order == (131, 2550)
    assert old.source_op == new.source_op == "UPDATE"


def test_real_rows_of_one_statement_share_a_position():
    _, events = read("shared-position-Books.avro")
    assert len(events) == 3 and len({e.order for e in events}) == 1


def test_real_backfill_rows_are_skipped_and_counted():
    f, events = read("mysql-backfill-AllDatatypeColumns.avro")
    assert events == [] and f.skipped_backfill > 0


def test_real_values_become_what_a_select_returns():
    _, events = read("mysql-cdc1-AllDatatypeColumns.avro")
    types = {
        "varchar_column": "varchar(20)", "tinyint_column": "tinyint", "date_column": "date",
        "float_column": "float(10,2)", "decimal_column": "decimal(10,2)", "datetime_column": "datetime",
        "timestamp_column": "timestamp", "time_column": "time", "year_column": "year", "blob_column": "blob",
        "enum_column": "enum('1','2','3')", "binary_column": "binary(20)", "bit_column": "bit(7)",
    }
    convert = select_form([{"name": n, "source_type": t, "data_type": t.split("(")[0]} for n, t in types.items()])
    got = {n: fn(events[0].payload[n]) for n, fn in convert.items()}
    assert got == {
        "varchar_column": "value2", "tinyint_column": 5, "date_column": date(2024, 2, 9), "float_column": 12.34,
        "decimal_column": Decimal("123.45"), "datetime_column": datetime(2024, 2, 9, 15, 30, 45),
        "timestamp_column": datetime(2024, 2, 9, 15, 30, 45), "time_column": timedelta(hours=15, minutes=30, seconds=45),
        "year_column": 2023, "blob_column": b"blob_data_2", "enum_column": "3",
        "binary_column": b"binary_2".ljust(20, b"\0"), "bit_column": b"\x19",
    }


def test_binlog_files_are_ordered_as_numbers():
    assert source_order("bin.1000000", 4) > source_order("bin.999999", 900)
    with pytest.raises(CdcConsistencyError):
        source_order("no-number", 4)


@pytest.mark.parametrize(
    ("column_type", "raw", "want"),
    [
        ("bigint unsigned", "18446744073709551615", 18446744073709551615),
        ("set('a','b','c')", "c,a", "a,c"),
        ("json", '{"a": 1}', '{"a": 1}'),
        ("float", 0.10000000149011612, 0.1),
        ("varchar(5)", None, None),
        ("bit(9)", 257, b"\x01\x01"),
    ],
)
def test_other_types(column_type, raw, want):
    col = {"name": "c", "source_type": column_type, "data_type": column_type.split("(")[0].split()[0]}
    assert select_form([col])["c"](raw) == want


@pytest.mark.parametrize("kind", ["binary(3)", "bit(1)", "date", "datetime", "time", "float", "bigint", "decimal(5,2)", "json"])
def test_null_stays_null(kind):
    fn = select_form([{"name": "c", "source_type": kind, "data_type": kind.split("(")[0]}])["c"]
    assert fn(None) is None


def test_digest_separates_different_rows_but_not_repeated_deletes():
    assert row_digest(False, {"id": 1, "v": 1}) != row_digest(False, {"id": 1, "v": 2})
    assert row_digest(True, {"id": 1, "v": 1}) == row_digest(True, {"id": 1, "v": 2})


def test_a_file_that_is_not_avro_stops_replication():
    with pytest.raises(CdcConsistencyError):
        ChangeFile(io.BytesIO(b"not avro"))
