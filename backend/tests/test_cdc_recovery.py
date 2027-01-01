"""Crash, outage and restart behaviour of the CDC agent on the in-memory source and target."""
from __future__ import annotations

import threading
import time

import pytest
from google.api_core import exceptions as gexc
from sqlalchemy import select

from app.agents.cdc_agent import CdcRowChange, TableCdcSpec, check_mysql_cdc_readiness, plan_row
from app.agents.cdc_transactions import CdcConsistencyError, CdcStreamInterrupted, CdcTargetUnavailable
from app.agents.values import ConversionError
from app.config import get_settings
from app.connectors.errors import TransientError
from app.connectors.factory import set_factories
from app.db import session_scope
from app.models import CdcCheckpoint, CdcDeadLetter, Job, LogEvent
from app.orchestration import jobs
from app.services.events import save_artifact
from tests.cdc_harness import BINLOG, commit, cust, rows


# ------------------------------------------------------------------------------ row planning
def _int(v):
    if v is None:
        raise ConversionError("NULL in NOT NULL column")
    return int(v)


SPEC = TableCdcSpec(
    table="t", pk=["id"], columns=["id", "v"], converters={"id": _int, "v": _int}, col_bases={"id": "INT64", "v": "INT64"}
)


def test_plan_primary_key_change_as_delete_then_upsert():
    old, new = plan_row("UPDATE", SPEC, {"before_values": {"id": 1, "v": 5}, "after_values": {"id": 2, "v": 5}})
    assert (old.mutation.kind, old.mutation.values) == ("delete", (1,))
    assert (new.mutation.kind, new.mutation.values) == ("upsert", (2, 5))


def test_plan_keeps_conversion_error_with_the_key():
    (u,) = plan_row("INSERT", SPEC, {"values": {"id": 7, "v": None}})
    assert u.mutation is None and u.source_pk == [7] and isinstance(u.error, ConversionError)


def test_plan_does_not_hide_programming_errors():
    broken = TableCdcSpec(table="t", pk=["id"], columns=["id", "v"], converters={"id": _int}, col_bases={})
    with pytest.raises(KeyError):
        plan_row("INSERT", broken, {"values": {"id": 1, "v": 2}})


def test_plan_rejects_rows_of_a_table_without_a_source_key():
    keyless = TableCdcSpec(table="t", pk=["_migration_row_id"], columns=["v"], converters={"v": _int}, col_bases={})
    (u,) = plan_row("DELETE", keyless, {"values": {"v": 2}})
    assert u.mutation is None and "no primary key" in str(u.error)


# ------------------------------------------------------------------------------ transactions and checkpoints
def test_source_transaction_is_one_atomic_commit(cdc):
    cdc.bulk()
    res = cdc.run([rows("INSERT", [cust(1000 + i) for i in range(1000)], 200), commit(250)])
    assert (res["events_applied"], res["commits"], cdc.target.commits) == (1000, 1, 1)
    assert cdc.start_pos()[1] == 250


def test_stop_inside_a_transaction_neither_writes_nor_moves_the_checkpoint(cdc):
    cdc.bulk()
    seen = []
    stream = [
        rows("INSERT", [cust(1000)], 200),
        commit(250),
        rows("INSERT", [cust(1001)], 300),
        rows("INSERT", [cust(1002)], 350),
        commit(400),
    ]
    res = cdc.run(stream, on_event=lambda *a: seen.append(a), should_stop=lambda: len(seen) >= 2)
    assert res["status"] == "paused"
    assert 1000 in cdc.customers() and 1001 not in cdc.customers()
    assert cdc.start_pos()[1] == 250

    cdc.run(stream[2:])
    assert {1000, 1001, 1002} <= cdc.customers().keys()


def test_explicit_start_position_survives_a_stop_inside_the_first_transaction(cdc):
    """Without a bulk boundary the next start would otherwise fall back to the current end of the binlog."""
    seen = []
    cdc.run(
        [rows("INSERT", [cust(1000)], 200), rows("INSERT", [cust(1001)], 210), commit(250)],
        log_file=BINLOG, log_pos=150, on_event=lambda *a: seen.append(a), should_stop=lambda: bool(seen),
    )
    assert cdc.start_pos()[1:] == (150, None, "db_checkpoint")


def test_stream_ending_inside_a_transaction_drops_only_the_open_part(cdc):
    cdc.bulk()
    res = cdc.run([rows("INSERT", [cust(1000)], 200), commit(250), rows("INSERT", [cust(1001)], 300)])
    assert res["binlog_pos"] == 250
    assert 1001 not in cdc.customers()


def test_crash_after_commit_before_checkpoint_replays_to_the_same_state(cdc, monkeypatch):
    cdc.bulk()
    before, after = cust(1000, "old"), cust(1001, "new")
    stream = [rows("INSERT", [before], 200), commit(250), rows("UPDATE", [(before, after)], 300), commit(350)]

    def crash(*_a, **_k):
        raise RuntimeError("process killed")

    with monkeypatch.context() as m:
        m.setattr("app.services.cdc_store.save_checkpoint", crash)
        with pytest.raises(RuntimeError, match="killed"):
            cdc.run(stream)
    assert cdc.start_pos()[3] == "bulk_start_boundary"

    cdc.run(stream)
    assert 1000 not in cdc.customers() and cdc.customers()[1001]["full_name"] == "new"
    assert cdc.start_pos()[1] == 350


def test_very_large_transaction_is_written_in_parts_but_checkpointed_once(cdc, monkeypatch):
    monkeypatch.setenv("CDC_MAX_BUFFERED_ROWS", "10")
    get_settings.cache_clear()
    cdc.bulk()
    positions = []
    stream = [rows("INSERT", [cust(1000 + 10 * n + i) for i in range(10)], 200 + n) for n in range(3)] + [commit(300)]
    cdc.target.commit_hook = lambda _m: positions.append(cdc.start_pos()[1])
    res = cdc.run(stream)
    assert res["events_applied"] == 30 and cdc.target.commits == 3
    assert positions == [102400] * 3  # still the bulk boundary while the transaction is open
    assert cdc.start_pos()[1] == 300


def test_backlog_combines_whole_transactions(cdc):
    cdc.bulk()
    old = time.time() - 600
    stream = []
    for n in range(50):
        stream += [rows("INSERT", [cust(1000 + n)], 200 + 10 * n, ts=old), commit(205 + 10 * n, ts=old)]
    res = cdc.run(stream)
    assert res["events_applied"] == 50 and cdc.target.commits < 10
    assert cdc.start_pos()[1] == 695


def test_same_key_changes_apply_in_order(cdc):
    cdc.bulk()
    a, b = cust(1000, "a"), cust(1000, "b")
    cdc.run([rows("INSERT", [a], 200), rows("UPDATE", [(a, b)], 210), rows("DELETE", [b], 220), rows("INSERT", [b], 230), commit(240)])
    assert cdc.customers()[1000]["full_name"] == "b"


def test_dry_run_writes_nothing_and_leaves_no_resume_position(cdc):
    cdc.bulk()
    res = cdc.run([rows("INSERT", [cust(1000)], 200), commit(250)], dry_run=True)
    assert res["events_applied"] == 1 and cdc.target.commits == 0
    assert cdc.start_pos()[1] == 102400


def test_unusable_start_position_is_not_saved(cdc):
    cdc.bulk()

    def refuse(**_kw):
        raise RuntimeError("Could not find first log file name in binary log index file")

    set_factories(source=lambda _o: cdc.source, target=lambda _o: cdc.target, cdc_stream=refuse)
    with pytest.raises(RuntimeError):
        cdc.run(None, log_file="typo.000001", log_pos=4)
    with session_scope() as s:
        assert s.get(CdcCheckpoint, cdc.mid) is None
    assert cdc.start_pos()[1] == 102400


def test_checkpoint_never_passes_a_dead_letter_that_could_not_be_stored(cdc, monkeypatch):
    cdc.bulk()
    stream = [rows("INSERT", [cust(1000)], 200), commit(250), rows("INSERT", [cust(1001, email=None)], 300), commit(350)]

    def broken(*_a, **_k):
        raise RuntimeError("state database unavailable")

    with monkeypatch.context() as m:
        m.setattr("app.agents.cdc_agent.CdcDeadLetter", broken)
        with pytest.raises(RuntimeError, match="state database"):
            cdc.run(stream)
    assert cdc.start_pos()[1] == 250
    cdc.run(stream[2:])
    assert cdc.dead_letters() == [1001] and cdc.start_pos()[1] == 350


def test_heartbeats_from_other_connectors_still_provide_a_position(cdc):
    cdc.bulk()
    assert cdc.post("heartbeat", binlog_file=BINLOG, binlog_pos=777).status_code == 202
    assert cdc.start_pos()[1] == 777


# ------------------------------------------------------------------------------ outages
def test_target_outage_does_not_skip_or_dead_letter_rows(cdc, monkeypatch):
    monkeypatch.setenv("CDC_OUTAGE_MAX_SECONDS", "0")
    get_settings.cache_clear()
    cdc.bulk()

    def down(_m):
        raise TransientError("UNAVAILABLE")

    cdc.target.commit_hook = down
    stream = [rows("INSERT", [cust(2000)], 200), commit(250)]
    with pytest.raises(CdcTargetUnavailable):
        cdc.run(stream)
    status = cdc.get("status")
    assert (status["status"], status["connected"], status["dlq_count"]) == ("error", False, 0)
    assert cdc.start_pos()[1] == 102400

    cdc.target.commit_hook = None
    cdc.run(stream)
    assert 2000 in cdc.customers()


def test_target_outage_is_reported_as_degraded_and_recovers(cdc):
    cdc.bulk()
    cdc.target.transient_failures_remaining = 8  # more than one full retry round
    beats = []
    res = cdc.run([rows("INSERT", [cust(2000)], 200), commit(250)], on_heartbeat=lambda p: beats.append(p["status"]))
    assert "degraded" in beats and res["status"] == "caught_up"
    assert 2000 in cdc.customers() and res["dlq_count"] == 0


def test_permission_error_stops_cdc_without_dead_letters(cdc):
    cdc.bulk()

    def denied(_m):
        raise gexc.PermissionDenied("spanner.databases.write")

    cdc.target.commit_hook = denied
    with pytest.raises(gexc.PermissionDenied):
        cdc.run([rows("INSERT", [cust(2000)], 200), commit(250)])
    assert cdc.dead_letters() == [] and cdc.start_pos()[1] == 102400


def test_source_reconnect_inside_a_transaction_rereads_it(cdc):
    cdc.bulk()
    opened = []

    def factory(**kw):
        opened.append(kw["log_pos"])
        if len(opened) == 1:
            def broken():
                yield rows("INSERT", [cust(1000)], 200)
                yield commit(250)
                yield rows("INSERT", [cust(1001)], 300)
                raise CdcStreamInterrupted("reset")
            return broken()
        return iter([rows("INSERT", [cust(1001)], 300), rows("INSERT", [cust(1002)], 320), commit(350)])

    set_factories(source=lambda _o: cdc.source, target=lambda _o: cdc.target, cdc_stream=factory)
    res = cdc.run(None)
    assert opened == [102400, 250]
    assert res["events_applied"] == 3 and {1000, 1001, 1002} <= cdc.customers().keys()


# ------------------------------------------------------------------------------ start position after bulk load
def test_bulk_pause_and_resume_keeps_the_first_boundary(cdc, monkeypatch):
    cdc.source.binlog["position"] = 1000
    real, calls = cdc.target.write_rows, []

    def pause_after_two(*a, **k):
        real(*a, **k)
        calls.append(1)
        if len(calls) == 2:
            with session_scope() as s:
                for j in s.scalars(select(Job).where(Job.type == "bulk_migration", Job.status == "running")):
                    j.stop_requested = True

    cdc.target.write_rows = pause_after_two
    assert cdc.bulk()["paused"] is True
    cdc.target.write_rows = real
    cdc.source.binlog["position"] = 9000
    res = cdc.bulk()
    assert res["started_binlog"]["position"] == 1000
    assert res["run_started_binlog"]["position"] == 9000
    assert cdc.start_pos()[1] == 1000


def test_boundary_survives_a_crash_during_bulk_load(cdc):
    cdc.source.binlog["position"] = 1000

    def crash(*_a, **_k):
        raise RuntimeError("killed")

    real, cdc.target.write_rows = cdc.target.write_rows, crash
    r = cdc.client.post(f"/api/migrations/{cdc.mid}/bulk/start", json={"sync": True})
    assert r.status_code != 200 or r.json()["result"].get("failed_tables") or r.json()["result"].get("errors")
    cdc.target.write_rows = real
    cdc.source.binlog["position"] = 9000
    assert cdc.start_pos()[1] == 1000


def test_full_reload_replaces_boundary_checkpoint_and_dead_letters(cdc):
    cdc.bulk()
    cdc.run([rows("INSERT", [cust(1000, email=None)], 200), commit(250)])
    assert cdc.start_pos()[1] == 250

    cdc.source.binlog["position"] = 500000
    cdc.bulk(reset_checkpoints=True, tables=["orders"])  # partial reload: other tables still need the old position
    assert cdc.start_pos()[1] == 250 and cdc.dead_letters() == [1000]

    cdc.bulk(reset_checkpoints=True)
    assert cdc.start_pos()[1] == 500000 and cdc.start_pos()[3] == "bulk_start_boundary"
    assert cdc.dead_letters() == []


def test_unknown_boundary_must_be_accepted_explicitly(cdc):
    good, cdc.source.binlog = cdc.source.binlog, None
    cdc.source.binlog_position = lambda: cdc.source.binlog
    cdc.bulk()
    cdc.source.binlog = good
    with pytest.raises(CdcConsistencyError, match="from_current"):
        cdc.start_pos()
    assert cdc.start_pos(from_current=True)[3] == "current_binlog_head"
    assert cdc.start_pos(log_file=BINLOG, log_pos=7)[3] == "explicit_args"


def test_migration_loaded_by_an_older_version_uses_its_first_bulk_summary(cdc):
    with session_scope() as s:
        for pos in (1000, 9000):
            save_artifact(s, cdc.mid, "bulk_summary", {"started_binlog": {"file": BINLOG, "position": pos}}, status="final")
    assert cdc.start_pos()[1] == 1000


# ------------------------------------------------------------------------------ dead letters
def test_bad_row_is_isolated_from_its_transaction_and_survives_restart(cdc):
    cdc.bulk()
    secret = "secret-customer-name"
    res = cdc.run([rows("INSERT", [cust(1000), cust(1001, secret, email=None), cust(1002)], 200), commit(250)])
    assert res["events_applied"] == 2 and {1000, 1002} <= cdc.customers().keys()

    cdc.run([CdcRowChange("HEARTBEAT", log_file=BINLOG, log_pos=300)])
    assert cdc.get("status")["dlq_count"] == 1
    assert cdc.dead_letters() == [1001]

    with session_scope() as s:  # row values must not leak into durable state
        logged = [f"{e.message} {e.data}" for e in s.scalars(select(LogEvent))]
        entries = [f"{d.source_pk} {d.error}" for d in s.scalars(select(CdcDeadLetter))]
        jobs_text = [str(j.result) for j in s.scalars(select(Job))]
    assert not any(secret in t for t in [*logged, *jobs_text, *entries, str(res)])


def test_later_change_to_the_same_key_supersedes_the_dead_letter(cdc):
    cdc.bulk()
    bad, good = cust(1000, email=None), cust(1000, "fixed")
    cdc.run([rows("INSERT", [bad], 200), commit(250)])
    cdc.run([rows("UPDATE", [(bad, good)], 300), commit(350)])
    assert cdc.dead_letters() == [] and cdc.dead_letters("superseded") == [1000]
    assert cdc.customers()[1000]["full_name"] == "fixed"


def test_too_many_dead_letters_stops_cdc_but_keeps_them(cdc, monkeypatch):
    monkeypatch.setenv("CDC_MAX_DLQ_EVENTS", "3")
    get_settings.cache_clear()
    cdc.bulk()
    with pytest.raises(RuntimeError, match="max DLQ"):
        cdc.run([rows("INSERT", [cust(1000 + i, email=None) for i in range(3)], 200), commit(250)])
    assert len(cdc.dead_letters()) == 3 and cdc.get("status")["status"] == "error"


# ------------------------------------------------------------------------------ concurrency
def test_new_cdc_job_waits_for_the_stopping_one(cdc):
    cdc.bulk()
    with session_scope() as s:
        old = jobs.enqueue_job(s, cdc.mid, "cdc_sync")
        old.status, old.stop_requested = "running", True
        old.started_at = old.heartbeat_at = jobs.utcnow()
        old_id = old.id
    opened_when = []

    def factory(**_kw):
        with session_scope() as s:
            opened_when.append(s.get(Job, old_id).status)
        return iter([])

    set_factories(source=lambda _o: cdc.source, target=lambda _o: cdc.target, cdc_stream=factory)

    def finish_old():
        with session_scope() as s:
            s.get(Job, old_id).status = "stopped"

    timer = threading.Timer(0.6, finish_old)
    timer.start()
    assert cdc.post("start", sync=True).status_code == 202
    timer.join()
    assert opened_when == ["stopped"]


def test_waiting_for_a_cdc_job_that_never_stops_gives_up(cdc):
    with session_scope() as s:
        for n in range(2):
            j = jobs.enqueue_job(s, cdc.mid, "cdc_sync")
            j.status = "running"
            j.started_at = j.heartbeat_at = jobs.utcnow()
            jid = j.id
            time.sleep(0.002)
    with pytest.raises(jobs.InvalidStateTransition, match="still running"):
        jobs._wait_for_cdc_writers(cdc.mid, jid, lambda: False, timeout=0.3)


# ------------------------------------------------------------------------------ readiness
@pytest.mark.parametrize(
    "bad", [{"binlog_transaction_compression": "ON"}, {"binlog_row_value_options": "PARTIAL_JSON"}]
)
def test_readiness_rejects_binlog_formats_the_reader_cannot_decode(cdc, bad):
    base = {**cdc.source.server_variables([]), "server_id": "1", "enforce_gtid_consistency": "ON"}
    cdc.source.server_variables = lambda _n: base
    assert check_mysql_cdc_readiness(cdc.source)["ready"] is True
    cdc.source.server_variables = lambda _n: {**base, **bad}
    assert check_mysql_cdc_readiness(cdc.source)["ready"] is False
