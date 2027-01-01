"""Managed CDC against a real MySQL binlog and the Spanner emulator. Only Datastream itself is simulated."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.agents.cdc_readiness import check_managed_cdc_readiness
from app.config import get_settings
from app.connectors.datastream_client import LocalStreamControl
from app.connectors.factory import ManagedCdcPipeline, set_factories
from app.connectors.object_store import LocalObjectStore
from app.db import create_all, init_engine, session_scope
from app.main import create_app
from app.models import CdcParkedKey, CdcStream, utcnow
from app.services import cdc_ledger, cdc_store
from app.services.events import latest_artifact
from tests.integration.conftest import make_mysql, make_spanner
from tests.integration.crashing_consumer import CRASH_EXIT
from tests.integration.datastream_sim import DatastreamSimulator

BACKEND = Path(__file__).resolve().parents[2]

SCHEMA = [
    "CREATE TABLE parent (id BIGINT PRIMARY KEY, name VARCHAR(100) NOT NULL, doc JSON, raw_data VARBINARY(64),"
    " amount DECIMAL(12,2), at DATETIME(6), kind ENUM('a','b'), code VARCHAR(20), UNIQUE KEY uq_code (code))",
    "CREATE TABLE child (id BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL, note TEXT, KEY idx_parent (parent_id),"
    " CONSTRAINT fk_child FOREIGN KEY (parent_id) REFERENCES parent(id))",
    "CREATE TABLE every_type (id INT PRIMARY KEY, t TINYINT, s SMALLINT UNSIGNED, m MEDIUMINT, i INT UNSIGNED,"
    " b BIGINT, f FLOAT, d DOUBLE, n DECIMAL(20,6), da DATE, dt DATETIME, ts TIMESTAMP NULL, ti TIME(3), y YEAR,"
    " c CHAR(8), e ENUM('x','y'), st SET('p','q','r'), bi BINARY(6), bl BLOB, j JSON, bt BIT(9))",
]


class Managed:
    def __init__(self, admin, root):
        self.admin, self.root = admin, root
        for stmt in SCHEMA:
            self.sql(stmt)
        self.client = TestClient(create_app())
        self.mid = self.client.post(
            "/api/migrations", json={"name": "it", "source_database": os.environ["CDC_IT_DATABASE"]}
        ).json()["id"]
        self.deploy()
        self.sim: DatastreamSimulator | None = None

    def deploy(self):
        self.post("discover-schema", sync=True)
        self.post("generate-ddl", sync=True)
        self.post("ddl/approve")
        self.post("deploy-schema", sync=True)

    def post(self, path, **body):
        r = self.client.post(f"/api/migrations/{self.mid}/{path}", json=body)
        assert r.status_code in (200, 202), r.text
        return r.json()

    def sql(self, stmt, args=None):
        with self.admin.cursor() as cur:
            cur.execute(stmt, args)
            return cur.fetchall()

    def many(self, stmt, rows):
        with self.admin.cursor() as cur:
            cur.executemany(stmt, rows)

    def bulk(self, **body):
        res = self.post("bulk/start", sync=True, **body)["result"]
        if self.sim is None:
            with session_scope() as s:
                st = s.get(CdcStream, self.mid)
            self.sim = DatastreamSimulator(self.root, os.environ["CDC_IT_DATABASE"], (st.start_file, st.start_pos))
        return res

    def replicate(self, **kw):
        self.sim.deliver(**kw)
        return self.consume()

    def consume(self):
        for _ in range(4):  # parked keys wait before their next attempt
            res = self.post("cdc/start", until_idle=True, sync=True)["result"]
            if not res["parked_keys"]:
                break
            with session_scope() as s:
                for k in s.query(CdcParkedKey):
                    k.next_attempt_at = utcnow()
        return res

    def issues(self):
        with session_scope() as s:
            return {(i.table_name, i.kind) for i in cdc_ledger.open_issues(s, self.mid)}

    def assert_identical(self, **options):
        """The project's own validator compares counts, aggregates and every row hash."""
        res = self.post("validation/run", sync=True, **options)["result"]
        if not res["passed"]:
            with session_scope() as s:
                report = latest_artifact(s, self.mid, "validation_report").content
            pytest.fail(json.dumps(report.get("tables"), default=str)[:3000])


@pytest.fixture()
def m(databases, monkeypatch, tmp_path):
    url = f"sqlite:///{(tmp_path / 'state.db').as_posix()}"
    for key, val in {
        "STATE_DB_URL": url,
        "EXECUTION_MODE": "inline",
        "BULK_WORKERS": "1",  # the emulator allows one read-write transaction at a time
        "CDC_FULL_LIST_INTERVAL_SECONDS": "0",
        "CDC_HEARTBEAT_INTERVAL_SECONDS": "1",
        "CDC_RETRY_BASE_DELAY": "0.05",
    }.items():
        monkeypatch.setenv(key, val)
    get_settings.cache_clear()
    engine = init_engine(url)
    create_all()
    root = tmp_path / "files"
    root.mkdir()
    pipeline = ManagedCdcPipeline(LocalObjectStore(root), LocalStreamControl(), local=True)
    set_factories(source=lambda _o: make_mysql(), target=lambda _o: make_spanner(), pipeline=lambda _o: pipeline)
    yield Managed(databases, root)
    set_factories()
    engine.dispose()
    get_settings.cache_clear()


def workload(p: Managed) -> None:
    p.many("INSERT INTO parent (id, name) VALUES (%s, %s)", [(i, "x" * 60) for i in range(1000, 1400)])
    p.sql("BEGIN")
    p.sql(
        "INSERT INTO parent VALUES (1, 'Zoë', '{\"k\": [1, {\"n\": null}], \"s\": \"é\"}', X'00FF10', 12.30,"
        " '2026-03-01 10:11:12.123456', 'b', 'c1')"
    )
    p.sql("INSERT INTO child VALUES (2, 1, 'second')")
    p.sql("COMMIT")
    p.sql("INSERT INTO parent (id, name) VALUES (50, 'moves')")
    p.sql("UPDATE parent SET id = 51, name = 'moved' WHERE id = 50")
    p.sql("UPDATE parent SET name = CONCAT('u', id) WHERE id BETWEEN 1000 AND 1299")
    p.sql("FLUSH BINARY LOGS")
    p.sql("DELETE FROM parent WHERE id BETWEEN 1200 AND 1399")
    p.sql("INSERT INTO parent (id, name) VALUES (1250, 'back again')")
    p.sql("INSERT INTO every_type VALUES (1, -5, 65535, -8388608, 4294967295, -9223372036854775808, 12.34, 0.1,"
          " 12345.678901, '1999-12-31', '2024-02-29 23:59:59', '2024-06-01 12:00:00', '-12:30:01.250', 2024, 'ab',"
          " 'y', 'r,p', X'0102', X'00FF', '{\"a\": 1.5, \"b\": \"ü\"}', b'100000001')")
    p.sql("INSERT INTO every_type (id) VALUES (2)")


# ------------------------------------------------------------------------------ delivery
@pytest.mark.parametrize("seed", [1, 2])
def test_shuffled_repeated_files_end_identical(m, seed):
    m.many("INSERT INTO parent (id, name) VALUES (%s, %s)", [(i, "old") for i in range(1, 1)] + [(i, "old") for i in range(2, 40)])
    m.bulk()
    m.sim.rng.seed(seed)
    workload(m)
    m.sql("DELETE FROM parent WHERE id = 7")
    res = m.replicate()
    assert (res["dlq_count"], res["parked_keys"], res["files_waiting"]) == (0, 0, 0)
    m.assert_identical()


def test_values_match_a_bulk_load_of_the_same_rows(m):
    """Rows written by CDC and rows copied by the bulk loader must be the same, type by type."""
    m.bulk()
    workload(m)
    m.replicate()
    query = "SELECT * FROM every_type ORDER BY id"
    by_cdc = make_spanner().execute(query)
    m.bulk(reset_checkpoints=True)
    by_bulk = make_spanner().execute(query)
    assert len(by_cdc) == 2 and [list(map(str, r)) for r in by_bulk] == [list(map(str, r)) for r in by_cdc]


def test_changes_during_the_bulk_load_are_kept(m):
    m.many("INSERT INTO parent (id, name) VALUES (%s, %s)", [(i, "start") for i in range(100, 1100)])
    stop = threading.Event()

    def writer():
        import pymysql

        from tests.integration.conftest import mysql_args

        db = pymysql.connect(**mysql_args(), database=os.environ["CDC_IT_DATABASE"], autocommit=True)
        n = 0
        with db.cursor() as cur:
            while not stop.is_set():
                n += 1
                cur.execute("UPDATE parent SET name = %s WHERE id = %s", (f"w{n}", 100 + n * 37 % 1000))
                cur.execute("DELETE FROM parent WHERE id = %s", (100 + n * 53 % 1000,))
                cur.execute("INSERT INTO parent (id, name) VALUES (%s, 'new')", (5000 + n,))
                time.sleep(0.002)
        db.close()

    t = threading.Thread(target=writer)
    t.start()
    try:
        m.bulk(batch_size=50)
    finally:
        stop.set()
        t.join()
    m.replicate()
    m.assert_identical()


@pytest.mark.parametrize(("at", "when"), [(1, "before"), (2, "after"), (1, "files"), (3, "before")])
def test_kill_the_process_and_resume(m, monkeypatch, at, when):
    monkeypatch.setenv("CDC_MAX_COMMIT_ROWS", "60")
    monkeypatch.setenv("CDC_MAX_BATCH_FILES", "3")
    get_settings.cache_clear()
    m.bulk()
    workload(m)
    m.sim.deliver()

    def consumer(crash_at):
        cmd = [sys.executable, "-m", "tests.integration.crashing_consumer", m.mid, str(m.root), str(crash_at), when]
        return subprocess.run(cmd, cwd=BACKEND, env=os.environ.copy(), capture_output=True, text=True, timeout=90)

    assert consumer(at).returncode == CRASH_EXIT
    done = consumer(0)
    assert done.returncode == 0, done.stderr[-2000:]
    m.consume()
    m.assert_identical()


# ------------------------------------------------------------------------------ constraints
def test_a_child_file_before_its_parent_file(m):
    m.bulk()
    m.sql("INSERT INTO parent (id, name) VALUES (1, 'p')")
    m.sql("INSERT INTO child VALUES (1, 1, 'c')")
    changes = m.sim.capture()
    m.sim.deliver([c for c in changes if c.table == "child"])
    res = m.post("cdc/start", until_idle=True, sync=True)["result"]
    # The source has the parent already, but only the parent's own change may write it.
    assert res["parked_keys"] == 1 and res["dlq_count"] == 0
    m.sim.deliver([c for c in changes if c.table == "parent"])
    assert m.consume()["parked_keys"] == 0
    m.assert_identical()


def test_swapped_unique_values(m):
    m.sql("INSERT INTO parent (id, name, code) VALUES (1, 'a', 'one'), (2, 'b', 'two')")
    m.bulk()
    m.sql("BEGIN")
    m.sql("UPDATE parent SET code = NULL WHERE id = 1")
    m.sql("UPDATE parent SET code = 'one' WHERE id = 2")
    m.sql("UPDATE parent SET code = 'two' WHERE id = 1")
    m.sql("COMMIT")
    changes = m.sim.capture()
    m.sim.deliver([c for c in changes if c.row["id"] == 1][-1:])  # 'two' is still taken on the target
    m.post("cdc/start", until_idle=True, sync=True)
    m.sim.deliver([c for c in changes if c.row["id"] == 2])
    assert m.consume()["parked_keys"] == 0
    m.sim.deliver(changes)
    m.consume()
    m.assert_identical()


def test_one_statement_that_shifts_all_keys(m):
    """Every key is deleted and inserted at a single position, so only the source knows the result."""
    m.many("INSERT INTO parent (id, name) VALUES (%s, %s)", [(i, f"n{i}") for i in range(1, 30)])
    m.bulk()
    m.sql("UPDATE parent SET id = id + 1 ORDER BY id DESC")
    m.replicate()
    m.assert_identical()


# ------------------------------------------------------------------------------ schema and operations
def test_added_column_end_to_end(m):
    m.sql("INSERT INTO parent (id, name) VALUES (1, 'a')")
    m.bulk()
    m.sql("UPDATE parent SET name = 'before' WHERE id = 1")
    before = m.sim.capture()
    m.sql("ALTER TABLE parent ADD COLUMN nick VARCHAR(30) NULL")
    m.sql("INSERT INTO parent (id, name, nick) VALUES (2, 'b', 'bee')")
    m.sql("INSERT INTO every_type (id) VALUES (9)")
    m.sim.deliver([*before, *m.sim.capture()])
    m.post("cdc/start", until_idle=True, sync=True)
    assert m.issues() == {("parent", "column_added")}
    assert make_spanner().count("every_type") == 1  # other tables go on
    m.deploy()
    m.consume()
    assert m.issues() == set()
    assert make_spanner().execute("SELECT id, nick FROM parent ORDER BY id") == [[1, None], [2, "bee"]]
    m.assert_identical()


def test_truncate_then_reload(m, monkeypatch):
    m.many("INSERT INTO every_type (id, c) VALUES (%s, %s)", [(i, "x") for i in range(1, 1201)])
    m.bulk()
    m.sql("TRUNCATE TABLE every_type")
    m.many("INSERT INTO every_type (id, c) VALUES (%s, %s)", [(i, "y") for i in (5, 700, 2000)])
    res = m.bulk(tables=["every_type"], reset_checkpoints=True, remove_extra_rows=True, batch_size=100)
    assert res["extra_rows_removed"] == 1198
    m.replicate()
    m.assert_identical()


def test_dead_letter_replay_survives_an_older_change(m):
    m.bulk()
    m.sql("INSERT INTO parent (id, name) VALUES (1, 'first')")
    first = m.sim.capture()
    m.sql("UPDATE parent SET name = 'second' WHERE id = 1")
    second = m.sim.capture()
    with session_scope() as s:
        from app.models import CdcDeadLetter

        ch = second[0]
        s.add(CdcDeadLetter(
            migration_id=m.mid, table_name="parent", source_op="UPDATE", source_pk=[1],
            key_hash=cdc_store.key_hash("parent", [1]), error="simulated", log_file=ch.log_file, log_pos=ch.log_pos,
        ))
    m.post("cdc/dlq/replay", sync=True)
    m.sim.deliver(first)
    m.consume()
    m.assert_identical()


def test_cutover_preparation_drains_and_freezes(m):
    m.bulk()
    workload(m)
    m.replicate()
    try:
        m.post("cutover/prepare", sync=True, freeze_source=True)
        assert make_mysql().is_read_only()
        r = m.client.get(f"/api/migrations/{m.mid}/cdc/pipeline").json()
        assert r["cutover_preparation"]["passed"] and r["cutover_preparation"]["row_hashes_compared"]
    finally:
        make_mysql().set_read_only(False)


def test_a_change_that_was_never_delivered_blocks_the_cutover(m):
    m.bulk()
    m.sql("INSERT INTO parent (id, name) VALUES (1, 'lost')")
    m.consume()
    r = m.client.post(f"/api/migrations/{m.mid}/cutover/prepare", json={"sync": True, "freeze_source": True})
    assert r.status_code == 409 and "validation" in r.json()["detail"]
    assert not make_mysql().is_read_only()


def test_readiness_reads_the_real_foreign_keys(m):
    m.sql("CREATE TABLE extra (id INT PRIMARY KEY, p BIGINT, FOREIGN KEY (p) REFERENCES parent(id) ON DELETE SET NULL)")
    res = check_managed_cdc_readiness(make_mysql(), None)
    fk = next(c for c in res["checks"] if c["key"] == "foreign_key_actions")
    assert not fk["passed"] and fk["value"][0].startswith("extra.")
