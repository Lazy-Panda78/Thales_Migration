"""Managed CDC: changes that arrive late, twice, out of order or not at all, and crashes at every step."""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

import pytest
from google.api_core import exceptions as gexc

from app.agents.cdc_consumer import ManagedCdcConsumer
from app.agents.cdc_transactions import CdcConsistencyError
from app.config import get_settings
from app.services import cdc_ledger
from tests.datastream_files import Column, scramble

I, U, X, D = "INSERT", "UPDATE-INSERT", "UPDATE-DELETE", "DELETE"


class Crash(BaseException):
    pass


# ------------------------------------------------------------------------------ order and repetition
def test_any_delivery_order_ends_at_the_newest_version(managed):
    managed.ready()
    rng = random.Random(7)
    changes = []
    for pos in range(1, 401):
        i = rng.randint(100, 120)
        kind = I if managed.row(i) is None else rng.choice([U, U, D])
        changes.append(managed.change(kind, i, pos, f"v{pos}"))
    for part in scramble(changes, rng, files=9):
        managed.file(*part)
        managed.consume()  # one file per run, so versions must survive between runs
    managed.same()
    assert managed.dead_letters() == [] and managed.parked() == {}
    before = managed.customers()
    managed.file(*rng.sample(changes, 60))
    assert managed.consume()["events_applied"] == 0
    assert managed.customers() == before


def test_a_late_insert_does_not_bring_back_a_deleted_row(managed):
    managed.ready()
    ins, dele = managed.change(I, 200, 10), managed.change(D, 200, 20)
    managed.file(dele)
    managed.consume()
    managed.file(ins)
    managed.consume()
    assert 200 not in managed.customers()


def test_source_time_does_not_decide_the_order(managed):
    """A statement that waited for a lock commits later but carries an earlier time."""
    managed.ready()
    now = datetime.now(timezone.utc)
    first = managed.change(U, 1, 10, "first", at=now)
    second = managed.change(U, 1, 20, "second", at=now - timedelta(seconds=2))
    managed.file(first, second)
    managed.consume()
    assert managed.customers()[1]["full_name"] == "second"


@pytest.mark.parametrize("split", [False, True])
def test_two_changes_at_one_position_are_settled_from_the_source(managed, split):
    managed.ready()
    a, b = managed.change(U, 1, 10, "truth"), managed.change(U, 1, 10, "older", apply=False)
    c = managed.change(X, 1, 10, apply=False)
    if split:
        for ev in (b, a, c):
            managed.file(ev)
            managed.consume()
    else:
        managed.file(a, b, c)
        managed.consume()
    assert managed.customers()[1]["full_name"] == "truth"
    assert managed.parked() == {}


def test_primary_key_update_moves_the_row(managed):
    managed.ready()
    managed.file(managed.change(X, 1, 10), managed.change(U, 301, 10, "moved"))
    managed.consume()
    managed.same()


def test_changes_from_before_the_bulk_load_are_ignored(managed):
    managed.ready()
    managed.file(managed.change(U, 1, -5, "old", apply=False, at=datetime.now(timezone.utc) - timedelta(hours=1)))
    assert managed.consume()["events_applied"] == 0
    managed.same()


# ------------------------------------------------------------------------------ crashes
@pytest.mark.parametrize("point", ["before_target_commit", "after_target_commit", "after_state_commit"])
@pytest.mark.parametrize("at", [1, 2, 3])
def test_crash_loses_and_repeats_nothing(managed, monkeypatch, point, at):
    monkeypatch.setenv("CDC_MAX_COMMIT_ROWS", "5")
    monkeypatch.setenv("CDC_MAX_BATCH_FILES", "1")
    get_settings.cache_clear()
    managed.ready()
    for f in range(4):
        managed.file(*[managed.change(I, 400 + f * 10 + i, f * 10 + i + 1, f"f{f}") for i in range(8)])
    calls = [0]

    def crash_after(real):
        def call(*a, **kw):
            out = real(*a, **kw)
            calls[0] += 1
            if calls[0] == at:
                raise Crash
            return out
        return call

    with monkeypatch.context() as m:
        if point == "before_target_commit":
            def hook(_mutations):
                calls[0] += 1
                if calls[0] == at:
                    raise Crash
            m.setattr(managed.target, "commit_hook", hook)
        elif point == "after_target_commit":
            m.setattr(managed.target, "apply_versioned", crash_after(managed.target.apply_versioned))
        else:
            m.setattr(cdc_ledger, "mark_applied", crash_after(cdc_ledger.mark_applied))
        with pytest.raises(Crash):
            managed.consume()
    managed.consume()
    managed.same()
    assert managed.files("found") == 0 and managed.files("applied") == 4


def test_two_consumers_reading_the_same_files_agree(managed):
    managed.ready()
    rng = random.Random(3)
    changes = [managed.change(U, rng.randint(1, 9), pos, f"v{pos}") for pos in range(1, 80)]
    for part in scramble(changes, rng):
        managed.file(*part)
    one, two = managed.consumer(), managed.consumer()
    real, entered = managed.target.apply_versioned, []

    def interleave(scope, batch):
        if not entered:  # the second worker does everything between the first one's read and write
            entered.append(1)
            two.run(until_idle=True)
        return real(scope, batch)

    managed.target.apply_versioned = interleave
    one.run(until_idle=True)
    managed.same()


def test_a_file_that_appears_late_in_an_old_folder_is_found(managed, monkeypatch):
    managed.ready()
    monkeypatch.setenv("CDC_LIST_LOOKBACK_SECONDS", "0")
    get_settings.cache_clear()
    managed.file(managed.change(U, 1, 10, "late"))
    c = managed.consumer()
    c.prefix, c.database = "", "thales"
    assert c.discover(full=False) == 0
    assert c.discover(full=True) == 1


# ------------------------------------------------------------------------------ rejected changes
def _reject(target, bad, exc):
    def hook(mutations):
        for m in mutations:
            if m.kind != "delete" and bad(dict(zip(m.columns, m.values))):
                raise exc
    target.commit_hook = hook


def test_a_child_waits_for_its_parent(managed):
    managed.ready()
    _reject(managed.target, lambda r: r.get("full_name") == "child" and 500 not in managed.customers(),
            gexc.FailedPrecondition("Foreign key constraint violated"))
    managed.file(managed.change(I, 501, 10, "child"), managed.change(I, 1, 11, "fine"))
    managed.consume()
    assert (501,) in managed.parked() and managed.customers()[1]["full_name"] == "fine"
    managed.file(managed.change(I, 500, 9, "parent"))
    with cdc_ledger_due(managed):
        managed.consume()
    managed.same()
    assert managed.parked() == {} and managed.dead_letters() == []


class cdc_ledger_due:
    """Parked keys are retried after a delay; make them due now."""

    def __init__(self, h):
        self.h = h

    def __enter__(self):
        from app.db import session_scope
        from app.models import CdcParkedKey, utcnow

        with session_scope() as s:
            for k in s.query(CdcParkedKey).filter_by(migration_id=self.h.mid):
                k.next_attempt_at = utcnow()

    def __exit__(self, *_):
        return False


def test_a_parked_key_becomes_a_dead_letter_and_replay_repairs_it(managed, monkeypatch):
    managed.ready()
    monkeypatch.setenv("CDC_PARK_MAX_SECONDS", "0")
    get_settings.cache_clear()
    _reject(managed.target, lambda r: r.get("full_name") == "bad", gexc.FailedPrecondition("no parent"))
    managed.file(managed.change(U, 1, 10, "bad"), managed.change(U, 2, 11, "ok"))
    managed.consume()
    with cdc_ledger_due(managed):
        managed.consume()
    assert managed.dead_letters() == [1] and managed.parked() == {}
    managed.target.commit_hook = None
    res = managed.post("dlq/replay", sync=True).json()["result"]
    assert len(res["replayed"]) == 1 if isinstance(res["replayed"], list) else res["replayed"] == 1
    managed.same()
    managed.file(managed.change(U, 1, 5, "ancient", apply=False))  # older than the repaired version
    managed.consume()
    managed.same()


def test_an_invalid_value_goes_straight_to_the_dead_letters_until_a_newer_change(managed):
    managed.ready()
    _reject(managed.target, lambda r: r.get("full_name") == "bad", gexc.InvalidArgument("too long"))
    managed.file(managed.change(U, 1, 10, "bad"))
    managed.consume()
    assert managed.dead_letters() == [1]
    managed.file(managed.change(U, 1, 5, "older", apply=False))
    managed.consume()
    assert managed.dead_letters() == [1]  # an older change does not settle it
    managed.file(managed.change(U, 1, 20, "good"))
    managed.consume()
    managed.same()
    assert managed.dead_letters() == []


def test_too_many_dead_letters_stop_replication(managed, monkeypatch):
    managed.ready()
    monkeypatch.setenv("CDC_MAX_DLQ_EVENTS", "3")
    get_settings.cache_clear()
    _reject(managed.target, lambda r: r.get("full_name") == "bad", gexc.InvalidArgument("too long"))
    managed.file(*[managed.change(U, i, 10 + i, "bad") for i in range(1, 6)])
    with pytest.raises(RuntimeError, match="DLQ"):
        managed.consume()


# ------------------------------------------------------------------------------ outages
def test_a_short_outage_is_reported_and_survived(managed, monkeypatch):
    managed.ready()
    monkeypatch.setenv("CDC_HEARTBEAT_INTERVAL_SECONDS", "0")
    get_settings.cache_clear()
    managed.file(managed.change(U, 1, 10, "x"))
    real, left = managed.pipeline.store.open, [3]

    def flaky(name, generation):
        if left[0]:
            left[0] -= 1
            raise ConnectionError("bucket unavailable")
        return real(name, generation)

    monkeypatch.setattr(managed.pipeline.store, "open", flaky)
    managed.consume()
    managed.same()
    assert "degraded" in {h["status"] for h in managed.get("status")["history"]}


def test_missing_permission_stops_at_once(managed, monkeypatch):
    managed.ready()
    managed.file(managed.change(U, 1, 10, "x"))

    def denied(name, generation):
        raise gexc.Forbidden("no access")

    monkeypatch.setattr(managed.pipeline.store, "open", denied)
    with pytest.raises(gexc.Forbidden):
        managed.consume()
    assert managed.files("found") == 1


# ------------------------------------------------------------------------------ schema changes
def _source_columns(managed, monkeypatch, edit):
    real = managed.source._meta_columns
    monkeypatch.setattr(managed.source, "_meta_columns", lambda: edit([dict(r) for r in real()]))


def test_a_new_column_pauses_only_its_table_until_the_schema_is_approved(managed, monkeypatch):
    managed.ready()
    nick = {"COLUMN_NAME": "nick", "COLUMN_TYPE": "varchar(20)", "DATA_TYPE": "varchar", "IS_NULLABLE": "YES"}

    def add(rows):
        last = max((r for r in rows if r["TABLE_NAME"] == "customers"), key=lambda r: r["ORDINAL_POSITION"])
        at = rows.index(last) + 1
        base = next(r for r in rows if r["TABLE_NAME"] == "customers" and r["COLUMN_NAME"] == "full_name")
        rows.insert(at, {**base, **nick, "COLUMN_DEFAULT": None, "ORDINAL_POSITION": last["ORDINAL_POSITION"] + 1})
        return rows

    old = managed.columns()
    _source_columns(managed, monkeypatch, add)
    managed.file(managed.change(U, 1, 10, "x"), columns=[*old, Column("nick", "varchar", "varchar(20)")])
    managed.job()
    assert managed.issues() == {("customers", "column_added")}
    assert managed.files("found") == 1 and managed.customers()[1]["full_name"] == "User 1"

    for path, body in (("discover-schema", {"sync": True}), ("generate-ddl", {"sync": True}), ("ddl/approve", {}),
                       ("deploy-schema", {"sync": True})):
        assert managed.client.post(f"/api/migrations/{managed.mid}/{path}", json=body).status_code == 200
    assert any("ADD COLUMN nick" in s for s in managed.target.ddl_statements)
    managed.target.columns["customers"]["nick"] = {"type": "STRING(20)", "nullable": True, "ordinal": 9}
    managed.file(managed.change(U, 2, 11, "y"), columns=old)  # written before the column existed
    for r in managed.source.tables_data["customers"]:
        r["nick"] = None
    managed.consume()
    assert managed.issues() == set() and managed.files("found") == 0
    managed.same()


def test_a_renamed_column_asks_for_a_reload_instead_of_writing_null(managed, monkeypatch):
    managed.ready()

    def rename(rows):
        for r in rows:
            if (r["TABLE_NAME"], r["COLUMN_NAME"]) == ("customers", "full_name"):
                r["COLUMN_NAME"] = "display_name"
        return rows

    _source_columns(managed, monkeypatch, rename)
    renamed = [Column("display_name", c.data_type, c.source_type) if c.name == "full_name" else c for c in managed.columns()]
    managed.file(managed.change(U, 1, 10, "x"), columns=renamed)
    managed.consume()
    assert managed.issues() == {("customers", "schema_changed")}
    assert managed.customers()[1]["full_name"] == "User 1"


def test_truncate_is_reported_by_row_counts_and_repaired_by_a_reload(managed, monkeypatch):
    managed.ready()
    monkeypatch.setenv("CDC_ROW_COUNT_INTERVAL_SECONDS", "0.001")
    get_settings.cache_clear()
    managed.source.tables_data["orders"][:] = managed.source.tables_data["orders"][:7]  # no events, like TRUNCATE
    c = managed.consumer()
    c.run(until_idle=True)
    c._next.clear()
    c._compare_row_counts()
    assert managed.issues() == {("orders", "row_count")}
    res = managed.bulk(tables=["orders"], reset_checkpoints=True, remove_extra_rows=True)
    assert res["extra_rows_removed"] == 53 and managed.issues() == set()
    assert managed.target.count("orders") == 7


# ------------------------------------------------------------------------------ source changes identity
def test_another_server_or_a_binlog_reset_is_refused(managed):
    managed.ready()
    managed.file(managed.change(U, 1, -90000, "x", at=datetime.now(timezone.utc) + timedelta(hours=1)))
    with pytest.raises(CdcConsistencyError, match="numbering was reset"):
        managed.consume()


def test_another_log_name_is_refused(managed):
    managed.ready()
    managed.file(managed.change(U, 1, 10, "x", log="replica-bin.000011"))
    with pytest.raises(CdcConsistencyError, match="source server changed"):
        managed.consume()


def test_a_full_reload_forgets_old_versions(managed):
    managed.ready()
    managed.file(managed.change(U, 1, 5000, "x"))
    managed.consume()
    managed.source.binlog["position"] = managed.source.binlog["position"] - 4000  # as after a move to a new server
    managed.bulk(reset_checkpoints=True)
    for f in managed.root.rglob("*.avro"):
        f.unlink()
    managed.file(managed.change(U, 1, 1500, "after"))
    managed.consume()
    managed.same()


def test_without_a_stream_there_is_a_clear_error(managed):
    with pytest.raises(CdcConsistencyError, match="no change stream"):
        ManagedCdcConsumer(managed.mid, managed.source, managed.target, managed.pipeline, managed.ddl()).run(until_idle=True)
