"""The bulk-load start boundary must be recorded before copying and survive pauses and crashes."""
from __future__ import annotations

import pytest
from sqlalchemy import select

from app.db import session_scope
from app.models import Job
from app.services import cdc_store


@pytest.fixture()
def load(env):
    """Returns (start_bulk, recorded_position) for a migration whose schema is deployed."""
    c = env["client"]
    mid = c.post("/api/migrations", json={"name": "boundary"}).json()["id"]
    for path in ("discover-schema", "generate-ddl", "ddl/approve", "deploy-schema"):
        assert c.post(f"/api/migrations/{mid}/{path}", json={"sync": True}).status_code == 200

    def start(**body):
        return c.post(f"/api/migrations/{mid}/bulk/start", json={"sync": True, **body})

    def recorded():
        with session_scope() as s:
            boundary = cdc_store.load_bulk_boundary(s, mid)
        return boundary.binlog and boundary.binlog["position"]

    return start, recorded


def test_boundary_is_stored_before_the_first_row_is_copied(env, load):
    start, recorded = load
    env["source"].binlog["position"] = 1000
    seen, real = [], env["target"].write_rows

    def write(*a, **k):
        seen.append(recorded())
        real(*a, **k)

    env["target"].write_rows = write
    assert start().status_code == 200
    assert seen and set(seen) == {1000}


def test_pause_and_resume_keep_the_first_boundary(env, load):
    start, recorded = load
    env["source"].binlog["position"] = 1000
    calls, real = [], env["target"].write_rows

    def write(*a, **k):
        real(*a, **k)
        calls.append(1)
        if len(calls) == 2:
            with session_scope() as s:
                s.scalar(select(Job).where(Job.type == "bulk_migration")).stop_requested = True

    env["target"].write_rows = write
    assert start().json()["result"]["paused"] is True
    env["source"].binlog["position"] = 9000
    res = start().json()["result"]
    assert (res["started_binlog"]["position"], res["run_started_binlog"]["position"]) == (1000, 9000)
    assert recorded() == 1000


def test_only_a_full_reload_moves_the_boundary(env, load):
    start, recorded = load
    env["source"].binlog["position"] = 1000
    start()
    env["source"].binlog["position"] = 9000
    start(reset_checkpoints=True, tables=["orders"])
    assert recorded() == 1000
    start(reset_checkpoints=True)
    assert recorded() == 9000


def test_dead_letter_key_hash_tells_types_and_tables_apart():
    keys = {cdc_store.key_hash("t", [1]), cdc_store.key_hash("t", ["1"]), cdc_store.key_hash("u", [1]), cdc_store.key_hash("t", [b"1"])}
    assert len(keys) == 4
