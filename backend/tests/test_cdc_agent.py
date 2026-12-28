"""Tests for integrated MySQL binlog CDC agent, readiness check, DLQ isolation, checkpoint resume & API."""
from __future__ import annotations

import json
import time
from decimal import Decimal

from app.agents.cdc_agent import CDCAgent, CdcRowChange, build_table_specs, normalize_row
from app.connectors.factory import set_factories
from app.db import session_scope
from app.models import Job
from app.orchestration.jobs import enqueue_job


def _bootstrap_migrated(c, mid: str) -> None:
    assert c.post(f"/api/migrations/{mid}/discover-schema", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/generate-ddl", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/ddl/approve").status_code == 200
    assert c.post(f"/api/migrations/{mid}/deploy-schema", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/bulk/start", json={"sync": True, "batch_size": 10}).status_code == 200


def test_cdc_readiness_endpoint_pass_and_fail(env):
    c = env["client"]
    src = env["source"]
    mid = c.post("/api/migrations", json={"name": "cdc-ready-test"}).json()["id"]

    # FakeSource needs server_id in server_variables; patch for readiness test
    orig_vars = src.server_variables
    src.server_variables = lambda names: {**orig_vars(names), "server_id": "1", "enforce_gtid_consistency": "ON"}

    r = c.get(f"/api/migrations/{mid}/cdc/readiness")
    assert r.status_code == 200
    body = r.json()
    assert body["ready"] is True
    assert body["binlog_position"]["file"] == "mysql-bin.000010"

    # Simulate misconfigured binlog_format=STATEMENT
    src.server_variables = lambda names: {**orig_vars(names), "server_id": "1", "binlog_format": "STATEMENT"}
    r_bad = c.get(f"/api/migrations/{mid}/cdc/readiness")
    assert r_bad.status_code == 200
    assert r_bad.json()["ready"] is False
    assert any("ROW" in err for err in r_bad.json()["errors"])


def test_cdc_insert_update_pkchange_delete_retry_and_dlq(env, tmp_path):
    c = env["client"]
    src = env["source"]
    tgt = env["target"]

    mig = c.post("/api/migrations", json={"name": "cdc-e2e"}).json()
    mid = mig["id"]
    _bootstrap_migrated(c, mid)

    now_ts = time.time()
    cp_file = tmp_path / ".cdc_checkpoint.json"

    events = [
        # 1. INSERT using UNKNOWN_COL{i} (binlog_row_metadata=MINIMAL)
        CdcRowChange(
            op="INSERT",
            table="customers",
            rows=[
                {
                    "values": {
                        "UNKNOWN_COL0": 9001,
                        "UNKNOWN_COL1": b"cdc9001@thales.test",
                        "UNKNOWN_COL2": "CDC Corp",
                        "UNKNOWN_COL3": "enterprise",
                        "UNKNOWN_COL4": Decimal("500000.00"),
                    }
                }
            ],
            log_file="mysql-bin.000010",
            log_pos=102500,
            timestamp=now_ts,
        ),
        # 2. Normal UPDATE
        CdcRowChange(
            op="UPDATE",
            table="customers",
            rows=[
                {
                    "before_values": {
                        "customer_id": 9001,
                        "email": "cdc9001@thales.test",
                        "full_name": "CDC Corp",
                        "tier": "enterprise",
                        "credit_limit": Decimal("500000.00"),
                    },
                    "after_values": {
                        "customer_id": 9001,
                        "email": "cdc9001@thales.test",
                        "full_name": "CDC Corp Updated",
                        "tier": "enterprise",
                        "credit_limit": Decimal("750000.00"),
                    },
                }
            ],
            log_file="mysql-bin.000010",
            log_pos=102700,
            timestamp=now_ts,
        ),
        # 3. UPDATE with Primary Key change (9001 -> 9002)
        CdcRowChange(
            op="UPDATE",
            table="customers",
            rows=[
                {
                    "before_values": {
                        "customer_id": 9001,
                        "email": "cdc9001@thales.test",
                        "full_name": "CDC Corp Updated",
                        "tier": "enterprise",
                        "credit_limit": Decimal("750000.00"),
                    },
                    "after_values": {
                        "customer_id": 9002,
                        "email": "cdc9002@thales.test",
                        "full_name": "CDC Corp Moved PK",
                        "tier": "gold",
                        "credit_limit": Decimal("750000.00"),
                    },
                }
            ],
            log_file="mysql-bin.000010",
            log_pos=102900,
            timestamp=now_ts,
        ),
        # 4. Poison event (NULL in NOT NULL column) -> isolated to DLQ, stream continues
        CdcRowChange(
            op="INSERT",
            table="customers",
            rows=[
                {
                    "values": {
                        "customer_id": 9003,
                        "email": None,  # NOT NULL -> ConversionError
                        "full_name": "Bad Row",
                        "tier": "standard",
                        "credit_limit": Decimal("10.00"),
                    }
                }
            ],
            log_file="mysql-bin.000010",
            log_pos=103000,
            timestamp=now_ts,
        ),
        # 5. DELETE moved PK 9002
        CdcRowChange(
            op="DELETE",
            table="customers",
            rows=[{"values": {"customer_id": 9002}}],
            log_file="mysql-bin.000010",
            log_pos=103200,
            timestamp=now_ts,
        ),
        # 6. Idle binlog heartbeat
        CdcRowChange(op="HEARTBEAT", log_file="mysql-bin.000010", log_pos=103250, timestamp=now_ts),
    ]

    captured_stream_args: dict = {}

    def _fake_stream_factory(**kwargs):
        captured_stream_args.update(kwargs)
        return iter(events)

    set_factories(source=lambda _o: src, target=lambda _o: tgt, cdc_stream=_fake_stream_factory)

    # Inject a transient Spanner failure on the first CDC write to verify retry
    tgt.transient_failures_remaining = 1

    res = c.post(
        f"/api/migrations/{mid}/cdc/start",
        json={"sync": True, "checkpoint_file": str(cp_file)},
    )
    assert res.status_code == 202
    data = res.json()["result"]

    # Started from exact bulk_start_boundary captured before bulk migration
    assert data["start_origin"] == "bulk_start_boundary"
    assert captured_stream_args["log_file"] == "mysql-bin.000010"
    assert captured_stream_args["log_pos"] == 102400

    assert data["counts"] == {"INSERT": 1, "UPDATE": 2, "DELETE": 1}
    assert data["events_applied"] == 4
    assert data["retries"] == 1
    assert data["dlq_count"] == 1
    assert data["binlog_file"] == "mysql-bin.000010"
    assert data["binlog_pos"] == 103250

    # Verify target Spanner state: neither 9001 (PK changed) nor 9002 (deleted) nor 9003 (DLQ) remain
    assert (9001,) not in tgt.tables["customers"]
    assert (9002,) not in tgt.tables["customers"]
    assert (9003,) not in tgt.tables["customers"]

    # Checkpoint JSON file persisted atomically
    cp_data = json.loads(cp_file.read_text(encoding="utf-8"))
    assert cp_data["log_file"] == "mysql-bin.000010"
    assert cp_data["log_pos"] == 103250

    # Control-plane status & checkpoint APIs updated
    st = c.get(f"/api/migrations/{mid}/cdc/status").json()
    assert st["connected"] is True
    assert st["binlog_pos"] == 103250
    assert st["events_applied"] == 4
    assert st["dlq_count"] == 1
    assert st["tables"]["customers"] == {"ins": 1, "upd": 2, "del": 1}

    cp_api = c.get(f"/api/migrations/{mid}/cdc/checkpoint").json()
    assert cp_api["binlog_file"] == "mysql-bin.000010"
    assert cp_api["binlog_pos"] == 103250

    # Next CDC run automatically resumes from DB checkpoint (103250), NOT bulk start (102400)
    captured_stream_args.clear()
    set_factories(source=lambda _o: src, target=lambda _o: tgt, cdc_stream=lambda **kw: (captured_stream_args.update(kw) or iter([])))
    res2 = c.post(f"/api/migrations/{mid}/cdc/start", json={"sync": True})
    assert res2.status_code == 202
    assert res2.json()["result"]["start_origin"] == "db_checkpoint"
    assert captured_stream_args["log_pos"] == 103250


def test_cdc_stop_duplicate_guard_and_cutover_non_blocking(env):
    c = env["client"]
    mid = c.post("/api/migrations", json={"name": "cdc-control-test"}).json()["id"]
    _bootstrap_migrated(c, mid)

    # Enqueue a running cdc_sync job directly (simulating live background stream)
    with session_scope() as s:
        j = enqueue_job(s, mid, "cdc_sync", {})
        j.status = "running"
        jid = j.id

    # Duplicate /cdc/start must be rejected with 409
    dup = c.post(f"/api/migrations/{mid}/cdc/start", json={})
    assert dup.status_code == 409

    # Cutover readiness check #5 ("no_active_jobs") must NOT treat running cdc_sync as a conflicting job
    readiness = c.get(f"/api/migrations/{mid}/cutover/readiness").json()
    no_active = next(g for g in readiness["automated_checks"] if g["key"] == "no_active_jobs")
    assert no_active["passed"] is True

    # /cdc/stop signals the active job cleanly
    stop_res = c.post(f"/api/migrations/{mid}/cdc/stop")
    assert stop_res.status_code == 200
    assert stop_res.json()["stopped_jobs"] == [jid]

    with session_scope() as s:
        j_after = s.get(Job, jid)
        assert j_after is not None and j_after.stop_requested is True


def test_cdc_default_b2b_schema_fallback_and_normalize_row():
    specs = build_table_specs(ddl_artifact=None)
    assert set(specs.keys()) == {"features", "customers", "products", "orders"}
    assert specs["orders"].pk == ["order_id"]

    normalized = normalize_row(
        {"UNKNOWN_COL0": 42, "UNKNOWN_COL1": "F-42"},
        ("feature_id", "feature_code"),
    )
    assert normalized == {"feature_id": 42, "feature_code": "F-42"}
