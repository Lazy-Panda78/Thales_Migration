"""Dead-letter API and replay on the in-memory source and target."""
from __future__ import annotations

from sqlalchemy import select

from app.config import get_settings
from app.connectors.errors import TransientError
from app.db import session_scope
from app.models import AuditEvent, Job, Migration
from app.orchestration import jobs
from tests.cdc_harness import commit, cust, rows


def test_list_shows_key_error_and_position(cdc):
    cdc.bulk()
    cdc.run([rows("INSERT", [cust(1000, email=None), cust(1001, email=None)], 200), commit(250)])
    page = cdc.get("dlq?limit=1&offset=1&table=customers")
    assert (page["pending"], page["total"], len(page["items"])) == (2, 2, 1)
    item = page["items"][0]
    assert (item["table"], item["op"], item["pk"], item["log_pos"]) == ("customers", "INSERT", [1001], 200)
    assert "NULL in NOT NULL column" in item["error"]
    assert cdc.get("dlq?table=orders")["total"] == 0


def test_replay_copies_the_current_source_row_or_removes_a_deleted_one(cdc):
    cdc.bulk()
    cdc.run([rows("INSERT", [cust(1000, email=None), cust(1001, email=None), cust(1002, email=None)], 200), commit(250)])
    cdc.source.tables_data["customers"].append(cust(1000, "current"))
    cdc.source.tables_data["customers"].append(cust(1002, email=None))  # still broken on the source
    cdc.target.tables["customers"][(1001,)] = cust(1001, "stale copy")

    r = cdc.post("dlq/replay", sync=True)
    assert r.status_code == 202, r.text
    assert (r.json()["result"]["replayed"], r.json()["result"]["failed"], r.json()["result"]["pending"]) == (2, 1, 1)
    assert cdc.customers()[1000]["full_name"] == "current"
    assert 1001 not in cdc.customers() and 1002 not in cdc.customers()
    (left,) = cdc.get("dlq")["items"]
    assert left["pk"] == [1002] and left["attempts"] == 1
    assert cdc.get("status")["dlq_count"] == 1


def test_replay_during_an_outage_keeps_entries_and_the_migration_state(cdc):
    cdc.bulk()
    cdc.run([rows("INSERT", [cust(1000, email=None)], 200), commit(250)])
    cdc.source.tables_data["customers"].append(cust(1000))

    def down(_m):
        raise TransientError("down")

    cdc.target.commit_hook = down
    with session_scope() as s:
        state = s.get(Migration, cdc.mid).state
    assert cdc.post("dlq/replay", sync=True).status_code == 502
    with session_scope() as s:
        assert s.get(Migration, cdc.mid).state == state
    assert cdc.get("dlq")["pending"] == 1


def test_replay_is_refused_while_cdc_runs_or_after_cutover(cdc):
    cdc.bulk()
    with session_scope() as s:
        job = jobs.enqueue_job(s, cdc.mid, "cdc_sync")
        job.status = "running"
        jid = job.id
    assert cdc.post("dlq/replay", sync=True).status_code == 409
    with session_scope() as s:
        s.get(Job, jid).status = "stopped"
        s.get(Migration, cdc.mid).state = "COMPLETED"
    assert cdc.post("dlq/replay", sync=True).status_code == 409


def test_cdc_and_bulk_are_refused_while_replay_runs(cdc):
    cdc.bulk()
    with session_scope() as s:
        jobs.enqueue_job(s, cdc.mid, "cdc_replay_dlq").status = "running"
    assert cdc.post("start", sync=True).status_code == 409
    assert cdc.client.post(f"/api/migrations/{cdc.mid}/bulk/start", json={"sync": True}).status_code == 409


def test_discard_needs_a_reason_and_is_audited(cdc):
    cdc.bulk()
    cdc.run([rows("INSERT", [cust(1000, email=None)], 200), commit(250)])
    eid = cdc.get("dlq")["items"][0]["id"]
    assert cdc.post(f"dlq/{eid}/discard").status_code == 422
    r = cdc.post(f"dlq/{eid}/discard", reason="test account, not needed")
    assert r.status_code == 200 and r.json()["status"] == "discarded"
    assert cdc.post(f"dlq/{eid}/discard", reason="again").status_code == 409
    assert cdc.post("dlq/999999/discard", reason="missing").status_code == 404
    assert cdc.get("status")["dlq_count"] == 0
    with session_scope() as s:
        assert s.scalar(select(AuditEvent).where(AuditEvent.action == "cdc_dlq_discarded")) is not None


def test_replay_and_discard_need_the_api_key(cdc, monkeypatch):
    monkeypatch.setenv("API_KEY", "test-only-key")
    get_settings.cache_clear()
    assert cdc.post("dlq/replay", sync=True).status_code == 401
    assert cdc.post("dlq/1/discard", reason="no key").status_code == 401
