"""The rule that makes repeated and reordered changes harmless."""
from __future__ import annotations

import itertools

import pytest

from app.agents.cdc_events import SourceOrder
from app.agents.cdc_versioned_apply import FROM_SOURCE, VersionedApplier, VersionedUnit, decide
from app.connectors.base import Mutation, RowVersion
from tests.fakes import FakeTarget

V = RowVersion


@pytest.mark.parametrize(
    ("stored", "new", "want"),
    [
        (None, V(1, 5, "a"), "apply"),
        (V(1, 5, "a"), V(1, 6, "b"), "apply"),
        (V(9, 900, "a"), V(10, 4, "b"), "apply"),
        (V(1, 5, "a"), V(1, 4, "b"), "stale"),
        (V(1, 5, "a"), V(1, 5, "a"), "duplicate"),
        (V(1, 5, "a"), V(1, 5, "b"), "conflict"),
        (V(1, 5, "a"), V(1, 5, FROM_SOURCE), "apply"),
        (V(1, 5, FROM_SOURCE), V(1, 5, "b"), "duplicate"),
    ],
)
def test_decide(stored, new, want):
    assert decide(stored, new) == want


def unit(pos, table="t", key=1, kind="upsert"):
    m = Mutation(kind, table, ("id", "v"), (key, pos)) if kind == "upsert" else Mutation("delete", table, ("id",), (key,))
    return VersionedUnit(
        source_op="UPDATE", table=table, source_pk=[key], mutation=m, error=None, key_hash=f"{table}{key}",
        order=SourceOrder(1, pos), log_file="bin.000001", digest=str(pos),
    )


def applier(target, **rank):
    return VersionedApplier(target, "m:1", table_rank=rank or {"t": 0}, index_counts={})


def test_every_delivery_order_gives_the_same_row():
    for order in itertools.permutations([unit(1), unit(2, kind="delete"), unit(3), unit(3)]):
        target = FakeTarget()
        target.tables, target.pks = {"t": {}}, {"t": ["id"]}
        for u in order:
            applier(target).apply_units([u])
        assert target.tables["t"] == {(1,): {"id": 1, "v": 3}}


def test_parents_are_written_first_and_deleted_last():
    target, seen = FakeTarget(), []
    target.tables, target.pks = {"p": {}, "c": {}}, {"p": ["id"], "c": ["id"]}
    target.commit_hook = lambda ms: seen.extend((m.kind, m.table) for m in ms)
    units = [unit(1, "c"), unit(2, "p"), unit(3, "p", 2, "delete"), unit(4, "c", 2, "delete")]
    applier(target, p=0, c=1).apply_units(units)
    assert seen == [("delete", "c"), ("delete", "p"), ("upsert", "p"), ("upsert", "c")]
