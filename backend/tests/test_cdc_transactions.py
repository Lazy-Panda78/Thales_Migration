"""Unit tests for binlog transaction tracking and the ordered applier. No database needed."""
from __future__ import annotations

import pytest
from google.api_core import exceptions as gexc

from app.agents.cdc_transactions import (
    BinlogTransactionTracker,
    CdcConsistencyError,
    CdcStopRequested,
    CdcStreamInterrupted,
    CdcTargetUnavailable,
    RowUnit,
    TransactionApplier,
)
from app.connectors.base import Mutation
from app.connectors.errors import TransientError, is_row_level_error
from app.connectors.spanner_client import _group_mutations


# ------------------------------------------------------------------------------ transaction tracker
def test_transaction_is_safe_only_after_commit():
    t = BinlogTransactionTracker()
    assert t.on_query("BEGIN") is False
    t.on_rows()
    assert t.on_query("SAVEPOINT `a`") is False
    t.on_rows()
    assert t.in_transaction
    assert t.on_commit() is True
    assert not t.in_transaction


@pytest.mark.parametrize("sql", ["COMMIT", "ROLLBACK", "commit;", "  Rollback  "])
def test_non_transactional_engines_end_with_a_query_event(sql):
    t = BinlogTransactionTracker()
    t.on_query("BEGIN")
    t.on_rows()
    assert t.on_query(sql) is True


def test_ddl_outside_a_transaction_is_a_safe_position():
    assert BinlogTransactionTracker().on_query("ALTER TABLE t ADD COLUMN x INT") is True


def test_mariadb_gtid_opens_a_transaction():
    t = BinlogTransactionTracker()
    t.on_begin()
    t.on_rows()
    assert t.on_commit() is True


@pytest.mark.parametrize("event", ["on_rows", "on_commit"])
def test_resuming_inside_a_transaction_is_refused(event):
    with pytest.raises(CdcConsistencyError, match="inside a transaction"):
        getattr(BinlogTransactionTracker(), event)()


def test_reconnect_inside_a_transaction_is_retried_from_the_checkpoint():
    t = BinlogTransactionTracker()
    t.on_query("BEGIN")
    with pytest.raises(CdcStreamInterrupted):
        t.on_rotate(artificial=True)


def test_rotate_between_transactions():
    t = BinlogTransactionTracker()
    assert t.on_rotate(artificial=True) is False
    assert t.on_rotate(artificial=False) is True


def test_xa_rows_are_refused_but_other_xa_transactions_pass():
    t = BinlogTransactionTracker()
    t.on_query("XA START X'31',X'',1")
    assert t.on_query("XA END X'31',X'',1") is False
    assert t.on_xa_prepare() is True
    assert t.on_query("XA COMMIT X'31',X'',1") is True
    t.on_query("XA START X'32',X'',1")
    with pytest.raises(CdcConsistencyError, match="XA"):
        t.on_rows()


# ------------------------------------------------------------------------------ applier
class RecordingTarget:
    """Atomic ordered target. ``check`` may raise to reject a whole commit."""

    def __init__(self, check=None):
        self.check = check
        self.commits: list[list[int]] = []
        self.calls = 0

    def apply_mutations(self, mutations):
        self.calls += 1
        if self.check:
            self.check(self, mutations)
        self.commits.append([m.values[0] for m in mutations])


def units(n: int) -> list[RowUnit]:
    return [RowUnit("INSERT", "t", [i], Mutation("upsert", "t", ("id", "v"), (i, 0)), row_id=i) for i in range(n)]


def applier(target, **kw):
    return TransactionApplier(target, **{"base_delay": 0.0, "sleep": lambda _s: None, **kw})


def test_one_commit_for_one_transaction():
    tgt = RecordingTarget()
    out = applier(tgt).apply(units(1000))
    assert out.commits == 1 and tgt.commits == [list(range(1000))]


def test_chunks_respect_row_mutation_and_byte_limits_and_keep_order():
    for kw in ({"max_commit_rows": 4}, {"max_mutations": 15}, {"max_bytes": 130}):
        tgt = RecordingTarget()
        applier(tgt, **kw).apply(units(10))
        assert [i for c in tgt.commits for i in c] == list(range(10))
        assert max(len(c) for c in tgt.commits) == 4, kw


def test_secondary_indexes_reduce_rows_per_commit():
    tgt = RecordingTarget()
    applier(tgt, max_mutations=15, index_counts={"T": 1}).apply(units(4))
    assert [len(c) for c in tgt.commits] == [2, 2]


def test_bad_rows_are_isolated_and_the_rest_applied_in_order():
    def reject(_t, muts):
        if {3, 6} & {m.values[0] for m in muts}:
            raise gexc.FailedPrecondition("constraint")

    tgt = RecordingTarget(reject)
    out = applier(tgt).apply(units(8))
    assert [u.source_pk for u in out.failed] == [[3], [6]]
    assert [i for c in tgt.commits for i in c] == [0, 1, 2, 4, 5, 7]


@pytest.mark.parametrize("exc", [gexc.PermissionDenied("x"), gexc.NotFound("Table not found: t"), KeyError("bug")])
def test_errors_that_affect_every_row_are_never_dead_lettered(exc):
    def fail(_t, _m):
        raise exc

    tgt = RecordingTarget(fail)
    with pytest.raises(type(exc)):
        applier(tgt).apply(units(4))
    assert tgt.calls == 1


def test_missing_interleaved_parent_is_a_row_error():
    assert is_row_level_error(gexc.NotFound("Parent row for row [1,1] in table child is missing."))


def test_short_outage_is_waited_out():
    seen = []

    def fail_nine(t, _m):
        if t.calls < 10:
            raise TransientError("down")

    tgt = RecordingTarget(fail_nine)
    out = applier(tgt, max_retries=2, on_outage=lambda _e, elapsed: seen.append(elapsed)).apply(units(3))
    assert out.commits == 1 and not out.failed and len(seen) == 3


def test_long_outage_stops_without_dead_letters():
    clock = iter(range(0, 1000, 10))

    def down(_t, _m):
        raise gexc.ServiceUnavailable("down")

    with pytest.raises(CdcTargetUnavailable):
        applier(RecordingTarget(down), max_retries=0, outage_max_seconds=30, monotonic=lambda: next(clock)).apply(units(1))


def test_stop_request_interrupts_an_outage():
    def down(_t, _m):
        raise TransientError("down")

    tgt = RecordingTarget(down)
    with pytest.raises(CdcStopRequested):
        applier(tgt, max_retries=0, should_stop=lambda: tgt.calls >= 2).apply(units(1))


def test_grouping_mutations_preserves_order():
    up, dl = (lambda i: Mutation("upsert", "t", ("id",), (i,))), (lambda i: Mutation("delete", "t", ("id",), (i,)))
    groups = _group_mutations([up(1), up(2), dl(1), up(1), up(3)])
    assert [(g[0], g[3]) for g in groups] == [("upsert", [[1], [2]]), ("delete", [[1]]), ("upsert", [[1], [3]])]
