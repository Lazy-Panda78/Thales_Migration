"""Real binlog, real GoogleSQL: lost-change scenarios that in-memory fakes cannot prove."""
from __future__ import annotations

import contextlib
import json
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import pymysql
import pytest
from fastapi.testclient import TestClient

from app.agents.cdc_agent import CDCAgent
from app.agents.cdc_transactions import CdcConsistencyError
from app.config import get_settings
from app.connectors.factory import set_factories
from app.db import create_all, init_engine, session_scope
from app.main import create_app
from app.services import cdc_store
from app.services.events import latest_artifact
from tests.integration.conftest import make_mysql, make_spanner, mysql_args
from tests.integration.crashing_cdc import CRASH_EXIT

BACKEND = Path(__file__).resolve().parents[2]

SCHEMA = [
    "CREATE TABLE parent (id BIGINT PRIMARY KEY, name VARCHAR(100) NOT NULL, doc JSON, raw_data VARBINARY(64),"
    " amount DECIMAL(12,2), at DATETIME(6), kind ENUM('a','b'))",
    "CREATE TABLE child (id BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL, note TEXT, KEY idx_parent (parent_id),"
    " CONSTRAINT fk_child FOREIGN KEY (parent_id) REFERENCES parent(id))",
]


class Pipeline:
    def __init__(self, admin):
        self.admin = admin
        for stmt in SCHEMA:
            self.sql(stmt)
        self.client = TestClient(create_app())
        self.start_migration("it")

    def start_migration(self, name):
        self.mid = self.client.post(
            "/api/migrations", json={"name": name, "source_database": os.environ["CDC_IT_DATABASE"]}
        ).json()["id"]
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

    def end(self):
        return self.sql("SHOW MASTER STATUS")[0][:2]

    def reached(self, end):
        with session_scope() as s:
            cp = cdc_store.load_checkpoint(s, self.mid)
        return cp is not None and (cp[0], cp[1]) >= end

    def cdc(self, **kw):
        """Run CDC in this process until it has applied everything written so far."""
        end = self.end()
        with session_scope() as s:
            ddl = dict(latest_artifact(s, self.mid, "ddl").content)
        src, tgt = make_mysql(), kw.pop("target", None) or make_spanner()
        return CDCAgent().run(
            tgt, src, migration_id=self.mid, ddl_artifact=ddl, should_stop=lambda: self.reached(end), **kw
        )

    def assert_identical(self, **options):
        """The project's own validator compares counts, aggregates and every row hash."""
        res = self.post("validation/run", sync=True, **options)["result"]
        if not res["passed"]:
            with session_scope() as s:
                report = latest_artifact(s, self.mid, "validation_report").content
            pytest.fail(json.dumps(report.get("tables"), default=str)[:3000])


@pytest.fixture()
def pipe(databases, monkeypatch, tmp_path):
    url = f"sqlite:///{(tmp_path / 'state.db').as_posix()}"
    for key, val in {
        "STATE_DB_URL": url,
        "EXECUTION_MODE": "inline",
        "BULK_WORKERS": "1",  # the emulator allows one read-write transaction at a time
        "CDC_CHECKPOINT_INTERVAL_SECONDS": "0",
        "CDC_HEARTBEAT_INTERVAL_SECONDS": "1",
        "CDC_RETRY_BASE_DELAY": "0.05",
        "CDC_SERVER_ID": str(uuid.uuid4().int % 4_000_000_000 + 1000),  # MySQL allows one reader per id
    }.items():
        monkeypatch.setenv(key, val)
    get_settings.cache_clear()
    engine = init_engine(url)
    create_all()
    set_factories(source=lambda _o: make_mysql(), target=lambda _o: make_spanner())
    yield Pipeline(databases)
    set_factories(None, None)
    engine.dispose()
    get_settings.cache_clear()


def workload(p: Pipeline) -> None:
    """Every kind of change the binlog can carry, in transactions of very different sizes."""
    p.many("INSERT INTO parent (id, name) VALUES (%s, %s)", [(i, "x" * 90) for i in range(1000, 2000)])
    p.sql("BEGIN")
    p.sql(
        "INSERT INTO parent VALUES (1, 'Zoë', '{\"k\": [1, {\"n\": null}], \"s\": \"é\"}', X'00FF10', 12.30,"
        " '2026-03-01 10:11:12.123456', 'b')"
    )
    p.sql("SAVEPOINT sp1")
    p.sql("INSERT INTO child VALUES (1, 1, 'first')")
    p.sql("ROLLBACK TO SAVEPOINT sp1")
    p.sql("INSERT INTO child VALUES (2, 1, 'second')")
    p.sql("COMMIT")
    p.sql("INSERT INTO parent (id, name) VALUES (50, 'moves')")
    p.sql("UPDATE parent SET id = 51, name = 'moved' WHERE id = 50")
    p.sql("UPDATE parent SET name = CONCAT('u', id) WHERE id BETWEEN 1000 AND 1799")
    p.sql("CREATE TABLE unrelated (id INT PRIMARY KEY)")
    p.sql("INSERT INTO unrelated VALUES (1)")
    p.sql("FLUSH BINARY LOGS")
    p.sql("DELETE FROM parent WHERE id BETWEEN 1500 AND 1999")
    p.sql("BEGIN")
    p.sql("DELETE FROM child WHERE id = 2")
    p.sql("INSERT INTO child VALUES (2, 51, 'reused key')")
    p.sql("COMMIT")
    p.sql("BEGIN")
    p.sql("INSERT INTO parent (id, name) VALUES (99, 'rolled back')")
    p.sql("ROLLBACK")


def test_bulk_then_cdc_matches_source(pipe):
    pipe.many("INSERT INTO parent (id, name) VALUES (%s, %s)", [(i, f"seed{i}") for i in range(100, 130)])
    pipe.post("bulk/start", sync=True)
    workload(pipe)
    res = pipe.cdc()
    assert res["dlq_count"] == 0
    pipe.assert_identical()


@pytest.mark.parametrize("when", ["before", "after"])
def test_process_killed_at_every_commit_loses_nothing(pipe, when):
    """Kill the process at its first, then second, then third commit, and so on, always resuming from the checkpoint."""
    pipe.post("bulk/start", sync=True)
    workload(pipe)
    file, pos = pipe.end()
    crashes = 0
    for attempt in range(1, 30):
        proc = subprocess.run(
            [sys.executable, "-B", "-m", "tests.integration.crashing_cdc", pipe.mid, file, str(pos), str(attempt), when],
            cwd=BACKEND, capture_output=True, text=True, timeout=60,
        )
        if proc.returncode != CRASH_EXIT:
            assert proc.returncode == 0, proc.stderr[-3000:]
            break
        crashes += 1
    assert crashes >= 2
    pipe.assert_identical()


def test_connection_killed_inside_a_transaction_loses_nothing(pipe):
    pipe.post("bulk/start", sync=True)
    pipe.many("INSERT INTO parent (id, name) VALUES (%s, %s)", [(i, "x" * 90) for i in range(3000)])
    killed = []

    def kill_dump_thread(*_a):
        if killed:
            return
        for row in pipe.sql("SHOW PROCESSLIST"):
            if row[4].startswith("Binlog Dump"):
                with contextlib.suppress(pymysql.err.OperationalError):  # already gone
                    pipe.sql(f"KILL {row[0]}")
                    killed.append(row[0])

    res = pipe.cdc(on_event=kill_dump_thread)
    assert killed and res["dlq_count"] == 0
    pipe.assert_identical()


def test_foreign_key_violation_is_isolated_then_repaired_by_replay(pipe):
    """A row the real target rejects goes to the dead-letter queue; its neighbours in the transaction are applied."""
    pipe.post("bulk/start", sync=True)
    pipe.sql("INSERT INTO parent (id, name) VALUES (1, 'ok')")
    pipe.cdc()
    pipe.sql("SET FOREIGN_KEY_CHECKS=0")
    pipe.many("INSERT INTO child VALUES (%s, %s, 'x')", [(1, 1), (2, 777), (3, 1)])
    pipe.sql("SET FOREIGN_KEY_CHECKS=1")
    res = pipe.cdc()
    assert res["dlq_count"] == 1
    assert sorted(r[0] for r in make_spanner().execute("SELECT id FROM child")) == [1, 3]

    pipe.sql("INSERT INTO parent (id, name) VALUES (777, 'late parent')")
    pipe.cdc()
    out = pipe.post("cdc/dlq/replay", sync=True)["result"]
    assert (out["replayed"], out["pending"]) == (1, 0)
    pipe.assert_identical()


def test_stop_and_restart_while_the_source_keeps_writing(pipe):
    pipe.post("bulk/start", sync=True)
    done = threading.Event()

    def writer():
        conn = pymysql.connect(**mysql_args(), database=os.environ["CDC_IT_DATABASE"])
        with conn.cursor() as cur:
            for n in range(60):
                cur.executemany(
                    "INSERT INTO parent (id, name) VALUES (%s, %s) ON DUPLICATE KEY UPDATE name=VALUES(name)",
                    [((n * 7 + i) % 500, f"v{n}") for i in range(100)],
                )
                cur.execute("DELETE FROM parent WHERE id = %s", (n * 5 % 500,))
                conn.commit()
        conn.close()
        done.set()

    t = threading.Thread(target=writer)
    t.start()
    runs = 0
    while not done.is_set():
        started = time.monotonic()
        with session_scope() as s:
            ddl = dict(latest_artifact(s, pipe.mid, "ddl").content)
        CDCAgent().run(
            make_spanner(), make_mysql(), migration_id=pipe.mid, ddl_artifact=ddl,
            should_stop=lambda at=started: time.monotonic() - at > 0.3,
        )
        runs += 1
    t.join()
    pipe.cdc()
    assert runs >= 1
    pipe.assert_identical()


def test_checkpoint_inside_a_transaction_is_refused(pipe):
    """Older versions could store such a position. Reading on from it would silently skip rows."""
    pipe.post("bulk/start", sync=True)
    file, start = pipe.end()
    pipe.many("INSERT INTO parent (id, name) VALUES (%s, %s)", [(i, "x" * 90) for i in range(500)])
    events = pipe.sql(f"SHOW BINLOG EVENTS IN '{file}' FROM {start}")
    first_rows_end = next(e[4] for e in events if e[2] == "Write_rows")
    with pytest.raises(CdcConsistencyError, match="inside a transaction"):
        pipe.cdc(log_file=file, log_pos=first_rows_end)
    assert make_spanner().count("parent") == 0


TYPES = {
    "enum": ("ENUM('a','it''s')", "'it''s'"),
    "set": ("SET('z','y','x')", "'x,z'"),
    "empty_set": ("SET('z','y') NOT NULL", "''"),
    "varbinary": ("VARBINARY(9)", "X'00FF'"),
    "ascii_binary": ("VARBINARY(9)", "'ascii'"),
    "padded_binary": ("BINARY(4)", "X'01000000'"),
    "latin1": ("VARCHAR(9) CHARACTER SET latin1", "'é'"),
    "text": ("TEXT", "'naïve 😀'"),
    "json": ("JSON", "'{\"k\": [1, 2.5, null, true, \"é\"], \"o\": {\"n\": -7}}'"),
    "json_scalar": ("JSON", "'\"plain\"'"),
    "bit": ("BIT(1)", "b'0'"),
    "bits": ("BIT(12)", "b'101000000001'"),
    "unsigned": ("INT UNSIGNED", "4294967295"),
    "tiny_unsigned": ("TINYINT UNSIGNED", "200"),
    "float": ("FLOAT", "0.1"),
    "double": ("DOUBLE", "0.1234567890123456"),
    "decimal": ("DECIMAL(20,6)", "-12345678901234.500001"),
    "time": ("TIME", "'-01:02:03'"),
    "datetime": ("DATETIME(6)", "'2026-03-01 10:11:12.123456'"),
    "timestamp": ("TIMESTAMP NULL", "'2026-03-01 10:11:12'"),
    "date": ("DATE", "'2026-03-01'"),
    "year": ("YEAR", "2026"),
}


@pytest.mark.parametrize("metadata", ["MINIMAL", "FULL"])
def test_cdc_writes_the_same_value_as_bulk_load_for_every_type(pipe, metadata):
    """Row 1 is copied by bulk load and row 2, with equal values, by CDC. They must be equal on the target."""
    cols = ", ".join(f"c_{n} {ddl}" for n, (ddl, _v) in TYPES.items())
    vals = ", ".join(v for _ddl, v in TYPES.values())
    pipe.sql("DROP TABLE child")
    pipe.sql("DROP TABLE parent")
    pipe.sql(f"CREATE TABLE types (id BINARY(4) PRIMARY KEY, {cols}) CHARACTER SET utf8mb4")
    pipe.sql(f"INSERT INTO types VALUES (X'01000000', {vals})")
    pipe.start_migration("types")
    pipe.post("bulk/start", sync=True)
    before = pipe.sql("SELECT @@GLOBAL.binlog_row_metadata")[0][0]
    pipe.sql(f"SET GLOBAL binlog_row_metadata = {metadata}")
    try:
        pipe.sql(f"INSERT INTO types VALUES (X'02000000', {vals})")
        pipe.sql(f"INSERT INTO types VALUES (X'03000000', {vals})")
        pipe.sql("DELETE FROM types WHERE id = X'03000000'")
        res = pipe.cdc()
    finally:
        pipe.sql(f"SET GLOBAL binlog_row_metadata = {before}")
    assert (res["dlq_count"], res["events_applied"]) == (0, 3)
    names = [f"c_{n}" for n in TYPES]
    bulk, cdc = make_spanner().execute(f"SELECT {', '.join(names)} FROM types ORDER BY id")
    assert dict(zip(names, map(str, cdc))) == dict(zip(names, map(str, bulk)))
    # SUM over a FLOAT column differs between the two engines even for bulk-loaded rows, so skip aggregates here.
    pipe.assert_identical(checks=["counts", "hashes"])


@pytest.mark.parametrize(
    ("statements", "message"),
    [
        (["SET SESSION binlog_transaction_compression = ON"], "compressed transaction"),
        (["SET SESSION binlog_row_value_options = PARTIAL_JSON"], "partial JSON"),
    ],
)
def test_undecodable_binlog_stops_cdc_instead_of_skipping_rows(pipe, statements, message):
    pipe.sql("INSERT INTO parent (id, name, doc) VALUES (1, 'x', JSON_OBJECT('a', REPEAT('y', 300), 'b', 1))")
    pipe.post("bulk/start", sync=True)
    _file, start = pipe.end()
    for stmt in statements:
        pipe.sql(stmt)
    pipe.sql("UPDATE parent SET doc = JSON_SET(doc, '$.b', 2) WHERE id = 1")
    with pytest.raises(CdcConsistencyError, match=message):
        pipe.cdc()
    with session_scope() as s:
        cp = cdc_store.load_checkpoint(s, pipe.mid)
    assert cp is None or cp[1] <= start


def test_xa_transaction_on_a_migrated_table_stops_cdc(pipe):
    pipe.post("bulk/start", sync=True)
    pipe.sql("XA START 'x1'")
    pipe.sql("INSERT INTO parent (id, name) VALUES (1, 'xa')")
    pipe.sql("XA END 'x1'")
    pipe.sql("XA PREPARE 'x1'")
    pipe.sql("XA ROLLBACK 'x1'")
    with pytest.raises(CdcConsistencyError, match="XA"):
        pipe.cdc()
    assert make_spanner().count("parent") == 0
