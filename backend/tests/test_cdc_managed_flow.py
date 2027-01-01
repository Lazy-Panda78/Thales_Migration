"""Managed CDC around the consumer: stream creation, bulk handoff, cutover preparation, health and API."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from app.agents.cdc_readiness import check_managed_cdc_readiness
from app.agents.cdc_transactions import CdcConsistencyError
from app.connectors.datastream_client import DatastreamControl, StreamStatus
from app.db import session_scope
from app.models import CdcStream, Job, Migration
from app.orchestration.jobs import enqueue_job, requeue_after_shutdown
from app.services import cdc_barrier, cdc_ledger, cdc_stream
from app.services.cdc_barrier import DrainBarrier, DrainFailed

U, I, D = "UPDATE-INSERT", "INSERT", "DELETE"


def stream(h):
    with session_scope() as s:
        return s.get(CdcStream, h.mid)


# ------------------------------------------------------------------------------ bulk handoff
def test_the_stream_runs_before_the_first_row_is_copied(managed, monkeypatch):
    order = []
    monkeypatch.setattr(managed.control, "run_from", lambda *a: order.append(("run_from", *a[1:])))
    real = managed.source.fetch_chunk
    monkeypatch.setattr(managed.source, "fetch_chunk", lambda *a, **k: order.append(("copy",)) or real(*a, **k))
    managed.bulk()
    assert order[0] == ("run_from", "mysql-bin.000010", 102400) and ("copy",) in order


def test_a_change_during_the_bulk_load_is_not_lost(managed, monkeypatch):
    real, done = managed.source.fetch_chunk, []

    def fetch(table, *a, **k):
        rows = real(table, *a, **k)
        if table == "customers" and not done:
            done.append(1)
            managed.file(managed.change(U, 1, 3, "changed while copying"))
        return rows

    monkeypatch.setattr(managed.source, "fetch_chunk", fetch)
    managed.bulk()
    managed.job()
    managed.same()


def test_a_crash_while_creating_the_stream_keeps_the_first_position(managed, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(managed.control, "create", lambda *a, **k: (_ for _ in ()).throw(ConnectionError("lost")))
        r = managed.client.post(f"/api/migrations/{managed.mid}/bulk/start", json={"sync": True})
        assert r.status_code == 500
    managed.source.binlog["position"] += 500
    managed.bulk()
    assert (stream(managed).start_pos, stream(managed).state) == (102400, "RUNNING")


def test_a_new_table_gets_a_replacement_stream_from_the_first_position(managed):
    managed.ready()
    first = stream(managed)
    managed.source.binlog["position"] += 900
    row = cdc_stream.ensure_stream(managed.mid, managed.source, managed.pipeline, [*first.tables, "extra"])
    assert row.stream_name.endswith("-2") and row.start_pos == first.start_pos and "extra" in row.tables


def test_a_deleted_stream_is_replaced_but_not_when_the_binlog_is_gone(managed, monkeypatch):
    managed.ready()
    real, name = managed.control.status, stream(managed).stream_name
    monkeypatch.setattr(managed.control, "status", lambda n: StreamStatus("MISSING") if n == name else real(n))
    query = managed.source.query
    monkeypatch.setattr(
        managed.source, "query",
        lambda sql, *a: [{"Log_name": "mysql-bin.000011"}] if "BINARY LOGS" in sql else query(sql, *a),
    )
    with pytest.raises(CdcConsistencyError, match="already removed"):
        cdc_stream.ensure_stream(managed.mid, managed.source, managed.pipeline, ["customers"])


def test_a_failover_needs_a_full_reload(managed, monkeypatch):
    query, server = managed.source.query, ["a"]
    monkeypatch.setattr(
        managed.source, "query",
        lambda sql, *a: [{"server_uuid": server[0]}] if "server_uuid" in sql else query(sql, *a),
    )
    managed.bulk()
    server[0] = "b"
    with pytest.raises(CdcConsistencyError, match="different MySQL server"):
        managed.consume()
    managed.bulk(reset_checkpoints=True)
    assert stream(managed).server_uuid == "b"
    managed.consume()


def test_options_of_the_old_reader_are_refused(managed):
    managed.ready()
    r = managed.post("start", from_current=True, sync=True)
    assert r.status_code == 400 and "from_current" in r.json()["detail"]


# ------------------------------------------------------------------------------ cutover
@pytest.fixture()
def drain(managed, monkeypatch):
    monkeypatch.setattr(cdc_barrier.time, "sleep", lambda _s: None)
    managed.ready()
    managed.job()

    def run(**body):
        return managed.client.post(
            f"/api/migrations/{managed.mid}/cutover/prepare", json={"sync": True, "freeze_source": True, **body}
        )

    return run


def readiness(h):
    r = h.client.get(f"/api/migrations/{h.mid}/cutover/readiness").json()
    return {c["key"]: c["passed"] for c in r["automated_checks"]}


def test_cutover_needs_a_preparation_that_is_still_valid(managed, drain):
    assert readiness(managed)["cdc_drained"] is False
    r = drain()
    assert r.status_code == 202, r.text
    assert r.json()["result"]["row_hashes_compared"] is True
    assert managed.source.read_only and managed.control.state == "PAUSED"
    assert readiness(managed)["cdc_drained"] is True
    for key in ("maintenance_window_announced", "app_config_prepared", "spanner_writes_guarded", "rollback_plan_reviewed"):
        managed.client.patch(f"/api/migrations/{managed.mid}/cutover/checklist/{key}", json={"status": "done"})
    approve = lambda: managed.client.post(f"/api/migrations/{managed.mid}/cutover/approve", json={})  # noqa: E731
    managed.source.binlog["position"] += 1  # somebody wrote after all
    r = approve()
    assert r.status_code == 409 and "changed after" in r.json()["detail"]
    managed.source.binlog["position"] -= 1
    assert approve().status_code == 200
    r = managed.client.post(f"/api/migrations/{managed.mid}/cutover/rollback", json={"reason": "drill"})
    assert r.status_code == 200 and managed.control.state == "RUNNING" and not managed.source.read_only


def test_a_file_that_was_never_applied_blocks_the_cutover(managed, drain):
    managed.file(managed.change(U, 1, 10, "waiting"))
    r = drain()
    assert r.status_code == 409 and "not applied" in r.json()["detail"]
    assert not managed.source.read_only and managed.control.state == "RUNNING"
    with session_scope() as s:
        assert s.get(Migration, managed.mid).state == "CDC_RUNNING"


def test_a_difference_without_any_event_blocks_the_cutover(managed, drain):
    managed.target.tables["customers"][(1,)]["full_name"] = "wrong"
    r = drain()
    assert r.status_code == 409 and "validation" in r.json()["detail"]


def test_writes_during_the_drain_block_the_cutover(managed, drain):
    real, seen = managed.source.binlog_position, []

    def moving():
        seen.append(1)
        pos = real()
        return {**pos, "position": pos["position"] + len(seen)}

    managed.source.binlog_position = moving
    r = drain(freeze_source=False, writes_stopped=True)
    assert r.status_code == 409 and "written to" in r.json()["detail"]


def test_unconfirmed_writes_and_open_issues_are_refused(managed, drain):
    assert drain(freeze_source=False).status_code == 422
    with session_scope() as s:
        cdc_ledger.raise_issue(
            s, managed.mid, table="*", kind="unsupported_events", action="investigate", detail="x", pauses_table=False
        )
    assert "unsupported_events" in drain().json()["detail"]
    issue = managed.get("issues")["items"][0]
    assert managed.post(f"issues/{issue['id']}/resolve", note="checked by hand").status_code == 200
    assert drain().status_code == 202


def test_a_drain_that_never_ends_times_out(managed, drain, monkeypatch):
    monkeypatch.setattr(managed.control, "freshness_seconds", lambda _n: 30.0)
    b = DrainBarrier(managed.mid, managed.source, managed.target, managed.pipeline, managed.ddl())
    b.deadline = 0
    with pytest.raises(DrainFailed, match="freshness is 30s"):
        b.run(freeze_source=True, writes_stopped=False, quick=False)
    assert not managed.source.read_only


# ------------------------------------------------------------------------------ operation
def test_shutdown_returns_the_job_but_a_user_stop_does_not(managed):
    with session_scope() as s:
        jobs = [enqueue_job(s, managed.mid, "cdc_sync") for _ in range(3)]
        jobs[0].status = "stopped"
        jobs[1].status, jobs[1].stop_requested = "running", True
        jobs[2].status = "failed"
        ids = [j.id for j in jobs]
    with session_scope() as s:
        assert requeue_after_shutdown(s, ids) == 2
    with session_scope() as s:
        assert [s.get(Job, i).status for i in ids] == ["queued", "running", "failed"]
        assert s.get(Job, ids[1]).stop_requested is False


def test_pipeline_status_and_stream_control(managed):
    assert managed.get("pipeline") == {"managed": False}
    managed.ready()
    managed.file(managed.change(U, 1, 10, "x"))
    managed.job()
    p = managed.get("pipeline")
    assert p["stream"]["state"] == "RUNNING" and p["files"]["applied"] == 1 and p["parked_keys"] == 0
    assert managed.post("stream/pause").json()["stream"]["state"] == "PAUSED"
    assert managed.post("stream/resume").json()["stream"]["state"] == "RUNNING"
    st = managed.get("status")
    assert (st["connector"], st["max_lag_threshold_seconds"]) == ("datastream", 120.0)


def test_discarded_events_open_an_issue_once(managed, monkeypatch):
    managed.ready()
    monkeypatch.setattr(managed.control, "unsupported_events", lambda *_a: 4)
    managed.consume()
    managed.consume()
    assert managed.issues() == {("*", "unsupported_events")}


def test_lag_grows_while_a_probe_is_missing(managed, monkeypatch):
    managed.ready()
    monkeypatch.setenv("CDC_PROBE_TABLE", "cdc_probe")
    from app.config import get_settings

    get_settings.cache_clear()
    c = managed.consumer()
    c.stream = stream(managed)
    written = []
    managed.source.write_probe = lambda table, token: written.append((table, token))
    assert c.lag_seconds() is None  # unknown is not zero
    c._write_probe()
    c._probes[written[0][1]] -= 300
    assert c.lag_seconds() >= 300
    from tests.datastream_files import Change, Column

    ch = managed.change(U, 1, 10, apply=False)
    managed.file(
        Change("cdc_probe", U, ch.log_file, ch.log_pos, {"id": 1, "token": written[0][1]}, ch.at), table="cdc_probe",
        columns=[Column("id", "int", "int"), Column("token", "varchar", "varchar(64)")],
    )
    c.run(until_idle=True)
    assert 299 < c._probe_latency < 400
    assert "cdc_probe" not in managed.target.tables


def test_readiness_refuses_unlogged_foreign_key_actions(managed, monkeypatch):
    query = managed.source.query
    rule = {"TABLE_NAME": "orders", "CONSTRAINT_NAME": "fk", "DELETE_RULE": "SET NULL", "UPDATE_RULE": "NO ACTION"}
    monkeypatch.setattr(
        managed.source, "query", lambda sql, *a: [rule] if "REFERENTIAL_CONSTRAINTS" in sql else query(sql, *a)
    )
    res = check_managed_cdc_readiness(managed.source, managed.ddl())
    assert not res["ready"] and any("SET NULL" in e for e in res["errors"])


# ------------------------------------------------------------------------------ Datastream client
class FakeDatastream:
    def __init__(self):
        self.calls = []

    def _op(self, name, kw):
        self.calls.append((name, kw))
        return SimpleNamespace(result=lambda _t: None)

    def create_stream(self, **kw):
        return self._op("create", kw)

    def run_stream(self, **kw):
        return self._op("run", kw)

    def update_stream(self, **kw):
        return self._op("update", kw)

    def get_stream(self, name):
        from google.api_core.exceptions import NotFound

        raise NotFound(name)


def control(client, metrics=None):
    return DatastreamControl(
        project="p", location="l", source_profile="s", destination_profile="d", rotation_seconds=15, rotation_mb=50,
        client=client, metrics=metrics,
    )


def test_datastream_requests():
    ds = FakeDatastream()
    c = control(ds)
    name = c.create("cdc-1", database="db", tables=["a", "b"], path="/cdc/cdc-1/")
    c.run_from(name, "bin.000003", 99)
    c.pause(name)
    created, run, paused = (kw for _n, kw in ds.calls)
    st = created["stream"]
    assert "backfill_none" in st and "backfill_all" not in st
    assert "binary_log_position" in st.source_config.mysql_source_config
    gcs = st.destination_config.gcs_destination_config
    assert gcs.path == "/cdc/cdc-1/" and gcs.file_rotation_interval.total_seconds() == 15 and "avro_file_format" in gcs
    pos = run["request"].cdc_strategy.specific_start_position.mysql_log_position
    assert (pos.log_file, pos.log_position) == ("bin.000003", 99)
    assert paused["stream"].state.name == "PAUSED" and paused["update_mask"] == {"paths": ["state"]}
    assert c.status(name).state == "MISSING"
    with pytest.raises(ValueError, match="FLUSH BINARY LOGS"):
        c.run_from(name, "bin.000003", 2**31)


def test_freshness_is_unknown_without_data():
    metrics = SimpleNamespace(list_time_series=lambda request: [])
    assert control(FakeDatastream(), metrics).freshness_seconds("x/streams/cdc-1") is None


# ------------------------------------------------------------------------------ Cloud Storage client
def test_cloud_storage_reads_pin_the_generation():
    from app.connectors.object_store import GcsObjectStore

    seen = {}

    class Blob:
        name, size, generation, time_created = "cdc/a.avro", 3, 42, None

        def download_to_file(self, out, checksum):
            seen["checksum"] = checksum
            out.write(b"abc")

    def blob(name, generation):
        seen.update(name=name, generation=generation)
        return Blob()

    folder = SimpleNamespace(name="cdc/", size=0, generation=1, time_created=None)
    store = object.__new__(GcsObjectStore)
    store._bucket = SimpleNamespace(blob=blob, list_blobs=lambda prefix, start_offset: [folder, Blob()])
    (info,) = store.list("cdc/")
    assert store.open(info.name, info.generation).read() == b"abc"
    assert seen == {"name": "cdc/a.avro", "generation": 42, "checksum": "auto"}
