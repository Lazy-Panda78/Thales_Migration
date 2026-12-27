"""End-to-end API, bulk migration, validation (aggregates + hashes), CDC status, cutover, rollback & worker tests."""
from __future__ import annotations

import json
from datetime import timedelta
from decimal import Decimal

from app.db import session_scope
from app.models import Job, utcnow
from app.orchestration.jobs import claim_next_job, enqueue_job, reclaim_stale_jobs


def test_full_migration_lifecycle_and_validation(env):
    c = env["client"]
    src = env["source"]
    tgt = env["target"]

    # 1. Connections & dashboard root
    assert c.get("/health").status_code == 200
    assert c.get("/").status_code == 200
    assert c.post("/api/connections/source/test", json={}).json()["ok"] is True
    assert c.post("/api/connections/target/test", json={}).json()["ok"] is True

    # 2. Create migration
    mig = c.post("/api/migrations", json={"name": "thales-4-tables"}).json()
    mid = mig["id"]
    assert mig["state"] == "CREATED"

    # 3. Discover schema + compatibility
    disc = c.post(f"/api/migrations/{mid}/discover-schema", json={"sync": True}).json()
    assert disc["result"]["tables"] == 4
    assert c.get(f"/api/migrations/{mid}").json()["state"] == "COMPATIBILITY_ASSESSED"

    # 4. Generate, approve & deploy DDL
    ddl_res = c.post(f"/api/migrations/{mid}/generate-ddl", json={"sync": True}).json()
    assert ddl_res["result"]["summary"]["tables"] == 4
    assert c.get(f"/api/migrations/{mid}/ddl?format=sql").status_code == 200
    assert c.post(f"/api/migrations/{mid}/ddl/approve").json()["status"] == "approved"

    dep = c.post(f"/api/migrations/{mid}/deploy-schema", json={"sync": True}).json()
    assert dep["result"]["verified"] is True
    assert c.get(f"/api/migrations/{mid}").json()["state"] == "TARGET_SCHEMA_READY"

    # 5. Bulk migration with transient Spanner retry injection
    tgt.transient_failures_remaining = 2
    bulk = c.post(f"/api/migrations/{mid}/bulk/start", json={"sync": True, "batch_size": 10, "workers": 2}).json()
    assert bulk["result"]["paused"] is False
    assert bulk["result"]["retries"] == 2
    assert bulk["result"]["rows_copied_this_run"] == 2 + 25 + 2 + 60  # 89 total rows across 4 tables

    bstat = c.get(f"/api/migrations/{mid}/bulk/status").json()
    assert bstat["percent_complete"] == 100.0
    assert bstat["total_retries"] == 2
    assert all(t["status"] == "completed" for t in bstat["tables"])

    # 6. Multi-level Data Validation (schema + counts + aggregates SUM/MIN/MAX + chunked hashes + samples + FK orphans)
    val = c.post(f"/api/migrations/{mid}/validation/run", json={"sync": True}).json()
    assert val["result"]["passed"] is True
    assert val["result"]["total_discrepancies"] == 0

    latest_val = c.get(f"/api/migrations/{mid}/validation/latest").json()["report"]
    orders_val = next(t for t in latest_val["tables"] if t["table"] == "orders")
    assert orders_val["checks"]["counts"]["match_pct"] == 100.0
    assert orders_val["checks"]["aggregates"]["passed"] is True
    assert "status" in orders_val["checks"]["aggregates"]["group_counts"]
    assert orders_val["checks"]["hashes"]["passed"] is True
    assert orders_val["checks"]["hashes"]["source_checksum"] == orders_val["checks"]["hashes"]["target_checksum"]
    assert orders_val["checks"]["fk_orphans"]["total_orphans"] == 0
    assert c.get(f"/api/migrations/{mid}").json()["state"] == "CUTOVER_READY"

    # 7. Validation catches real data corruption (aggregate + hash pinpoint)
    tgt.tables["orders"][(1,)]["total_amount"] += Decimal("99.00")
    val_bad = c.post(f"/api/migrations/{mid}/validation/run", json={"sync": True}).json()
    assert val_bad["result"]["passed"] is False
    bad_rep = c.get(f"/api/migrations/{mid}/validation/latest").json()["report"]
    bad_orders = next(t for t in bad_rep["tables"] if t["table"] == "orders")
    assert bad_orders["checks"]["aggregates"]["passed"] is False
    assert bad_orders["checks"]["hashes"]["passed"] is False
    assert bad_orders["checks"]["hashes"]["discrepancies"][0]["columns"] == ["total_amount"]

    # Restore valid value and re-validate
    tgt.tables["orders"][(1,)]["total_amount"] -= Decimal("99.00")
    assert c.post(f"/api/migrations/{mid}/validation/run", json={"sync": True}).json()["result"]["passed"] is True

    # 8. CDC Read-Only Heartbeat Monitoring
    hb_res = c.post(
        f"/api/migrations/{mid}/cdc/heartbeat",
        json={
            "connector": "binlog-direct", "status": "running", "binlog_file": "mysql-bin.000010",
            "binlog_pos": 102400, "lag_seconds": 0.4, "events_applied": 120, "events_per_sec": 35.0,
            "errors": 0, "dlq_count": 0, "tables": {"orders": {"ins": 100, "upd": 20, "del": 0}},
        },
    )
    assert hb_res.status_code == 202
    cdc_stat = c.get(f"/api/migrations/{mid}/cdc/status").json()
    assert cdc_stat["connected"] is True
    assert cdc_stat["lag_within_threshold"] is True
    assert cdc_stat["events_applied"] == 120

    # 9. Cutover Readiness -> Manual Checklist -> Execute Cutover -> Rollback Drift Check -> Complete
    readiness = c.get(f"/api/migrations/{mid}/cutover/readiness").json()
    assert readiness["ready"] is False  # manual checks still pending
    assert c.post(f"/api/migrations/{mid}/cutover/approve", json={}).status_code == 409

    for item in readiness["manual_checks"]:
        r = c.patch(f"/api/migrations/{mid}/cutover/checklist/{item['key']}", json={"status": "done"})
        assert r.status_code == 200

    assert c.get(f"/api/migrations/{mid}/cutover/readiness").json()["ready"] is True

    co = c.post(f"/api/migrations/{mid}/cutover/approve", json={"freeze_source": True, "run_final_validation": True}).json()
    assert co["state"] == "CUTOVER_IN_PROGRESS"
    assert src.is_read_only() is True

    # Simulate an unintended post-cutover write to Spanner before rollback
    tgt.tables["features"][(999,)] = {"feature_id": 999, "code": "F99", "name": "Rogue", "enabled": 1, "created_at": None}
    rb = c.post(f"/api/migrations/{mid}/cutover/rollback", json={"reason": "App error spike", "unfreeze_source": True}).json()
    assert rb["state"] == "NEEDS_ATTENTION"
    assert src.is_read_only() is False
    assert rb["report"]["target_writes_detected"] is True
    assert rb["report"]["safe_clean_rollback"] is False

    # Clean up rogue row, resume, re-cutover and complete
    del tgt.tables["features"][(999,)]
    c.post(f"/api/migrations/{mid}/resume", json={"target_state": "CUTOVER_READY"})
    assert c.post(f"/api/migrations/{mid}/cutover/approve", json={"freeze_source": True}).json()["state"] == "CUTOVER_IN_PROGRESS"
    done = c.post(f"/api/migrations/{mid}/cutover/complete", json={"notes": "All green"}).json()
    assert done["state"] == "COMPLETED"

    # Audit trail & logs recorded
    assert len(c.get(f"/api/migrations/{mid}/audit").json()) >= 6
    assert len(c.get(f"/api/migrations/{mid}/logs").json()) >= 10


def test_cdc_checkpoint_file_polling(env, tmp_path, monkeypatch):
    cp_file = tmp_path / "cdc_checkpoint.json"
    cp_file.write_text(json.dumps({"binlog_file": "mysql-bin.000099", "binlog_pos": 5555, "lag_seconds": 0.2, "events_applied": 42}))
    monkeypatch.setenv("CDC_CHECKPOINT_FILE", str(cp_file))
    from app.config import get_settings
    get_settings.cache_clear()

    c = env["client"]
    mid = c.post("/api/migrations", json={"name": "cdc-file-test"}).json()["id"]
    stat = c.get(f"/api/migrations/{mid}/cdc/status").json()
    assert stat["source"] == "checkpoint_file"
    assert stat["binlog_file"] == "mysql-bin.000099"
    assert stat["events_applied"] == 42


def test_worker_claim_and_stale_reclaim(env):
    c = env["client"]
    mid = c.post("/api/migrations", json={"name": "worker-test"}).json()["id"]

    with session_scope() as s:
        j = enqueue_job(s, mid, "discover_schema", {})
        jid = j.id

    with session_scope() as s:
        claimed = claim_next_job(s, "worker-1")
        assert claimed is not None and claimed.id == jid
        assert claim_next_job(s, "worker-2") is None  # already claimed
        # Simulate worker crash (stale heartbeat)
        claimed.heartbeat_at = utcnow() - timedelta(seconds=300)

    with session_scope() as s:
        assert reclaim_stale_jobs(s) == 1
        j_after = s.get(Job, jid)
        assert j_after is not None and j_after.status == "queued"
