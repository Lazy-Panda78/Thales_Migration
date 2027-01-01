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


def test_fast_bulk_mode_deferred_indexes_prefetch_and_mutation_cap(env):
    from app.agents.bulk_loader import compute_safe_commit_batch

    # 20-col table with 5 live indexes: 20 + 1 + 15 = 36 mut/row -> 85% of 80k = 68k -> max 1,888 rows
    assert compute_safe_commit_batch(5000, num_columns=20, live_index_count=5) == 1888
    # Same table with deferred indexes (0 live indexes): 20 + 1 = 21 mut/row -> max 3,238 rows
    assert compute_safe_commit_batch(5000, num_columns=20, live_index_count=0) == 3238

    c = env["client"]
    tgt = env["target"]
    mid = c.post("/api/migrations", json={"name": "fast-bulk-defer-test"}).json()["id"]
    assert c.post(f"/api/migrations/{mid}/discover-schema", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/generate-ddl", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/ddl/approve").status_code == 200

    # Phase 1: Deploy tables ONLY (defer secondary indexes for fast bulk load)
    dep = c.post(f"/api/migrations/{mid}/deploy-schema", json={"sync": True, "defer_indexes": True}).json()["result"]
    assert dep["verified"] is True
    assert dep["applied_count"] == 4
    assert dep["deferred_indexes_count"] == 4
    assert len(tgt.list_indexes()) == 0

    # Phase 2: Bulk load with pipelined prefetch (fetch_size=25, commit batch=10) -> auto-creates deferred indexes
    bulk = c.post(
        f"/api/migrations/{mid}/bulk/start",
        json={"sync": True, "batch_size": 10, "fetch_size": 25, "workers": 4, "partitions_per_table": 4},
    ).json()["result"]
    assert bulk["paused"] is False
    assert bulk["rows_copied_this_run"] == 89
    assert bulk["deferred_indexes_applied"] == 4
    assert len(tgt.list_indexes()) == 4

    # Phase 3: Full 6-level validation (including schema + index parity) passes 100%
    val = c.post(f"/api/migrations/{mid}/validation/run", json={"sync": True}).json()["result"]
    assert val["passed"] is True
    assert val["total_discrepancies"] == 0
    vstat = c.get(f"/api/migrations/{mid}/validation/status").json()
    assert vstat["status"] == "completed"
    assert vstat["progress"]["percent_complete"] == 100.0
    assert vstat["progress"]["tables_completed"] == 4


def test_parallel_partitioned_hash_validation_catches_all_discrepancies(env):
    from datetime import datetime
    from decimal import Decimal

    c = env["client"]
    src = env["source"]
    tgt = env["target"]

    # Seed 300 orders so parallel hash partitioning (chunk_size=100, workers=4 -> 300 >= 200) activates
    src.tables_data["orders"] = [
        {
            "order_id": i,
            "customer_id": ((i - 1) % 25) + 1,
            "product_id": 10 if i % 2 == 0 else 20,
            "quantity": (i % 5) + 1,
            "total_amount": Decimal("1499.50") * ((i % 5) + 1),
            "status": ["pending", "paid", "shipped", "cancelled"][i % 4],
            "ordered_at": datetime(2026, 2, (i % 28) + 1, 12, 0, 0),
        }
        for i in range(1, 301)
    ]

    mid = c.post("/api/migrations", json={"name": "parallel-hash-val-test"}).json()["id"]
    assert c.post(f"/api/migrations/{mid}/discover-schema", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/generate-ddl", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/ddl/approve").status_code == 200
    assert c.post(f"/api/migrations/{mid}/deploy-schema", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/bulk/start", json={"sync": True, "batch_size": 50}).status_code == 200

    # 1. Clean pass across 4 parallel partitions
    res = c.post(
        f"/api/migrations/{mid}/validation/run",
        json={"sync": True, "tables": ["orders"], "hash_chunk_size": 100, "hash_workers": 4},
    ).json()["result"]
    assert res["passed"] is True
    rep = c.get(f"/api/migrations/{mid}/validation/latest").json()["report"]
    h = rep["tables"][0]["checks"]["hashes"]
    assert h["passed"] is True
    assert h["partitions_used"] == 4
    assert h["rows_hashed"] == 300
    assert h["source_checksum"] == h["target_checksum"]
    assert h["xor_match"] is True and h["sum64_match"] is True

    # 2. Corrupt a single value in a middle partition -> exact row & column pinpointed
    orig_amount = tgt.tables["orders"][(150,)]["total_amount"]
    tgt.tables["orders"][(150,)]["total_amount"] = Decimal("999999.99")
    res_bad = c.post(
        f"/api/migrations/{mid}/validation/run",
        json={"sync": True, "tables": ["orders"], "checks": ["hashes"], "hash_chunk_size": 100, "hash_workers": 4},
    ).json()["result"]
    assert res_bad["passed"] is False
    rep_bad = c.get(f"/api/migrations/{mid}/validation/latest").json()["report"]
    h_bad = rep_bad["tables"][0]["checks"]["hashes"]
    assert h_bad["partitions_used"] == 4
    assert h_bad["discrepancy_count"] == 1
    assert h_bad["discrepancies"][0]["type"] == "value_mismatch"
    assert h_bad["discrepancies"][0]["pk"] == ["150"]
    assert h_bad["discrepancies"][0]["columns"] == ["total_amount"]
    assert h_bad["source_checksum"] != h_bad["target_checksum"]

    # 3. Restore row 150, then inject rogue extra rows below min_pk (0) & above max_pk (999) + delete row 225
    tgt.tables["orders"][(150,)]["total_amount"] = orig_amount
    sample_row = dict(tgt.tables["orders"][(1,)])
    tgt.tables["orders"][(0,)] = {**sample_row, "order_id": 0}
    tgt.tables["orders"][(999,)] = {**sample_row, "order_id": 999}
    del tgt.tables["orders"][(225,)]

    res_gaps = c.post(
        f"/api/migrations/{mid}/validation/run",
        json={"sync": True, "tables": ["orders"], "checks": ["hashes"], "hash_chunk_size": 100, "hash_workers": 4},
    ).json()["result"]
    assert res_gaps["passed"] is False
    rep_gaps = c.get(f"/api/migrations/{mid}/validation/latest").json()["report"]
    h_gaps = rep_gaps["tables"][0]["checks"]["hashes"]
    assert h_gaps["discrepancy_count"] == 3
    found = {(d["type"], tuple(str(x) for x in d["pk"])) for d in h_gaps["discrepancies"]}
    assert ("extra_in_target", ("0",)) in found
    assert ("extra_in_target", ("999",)) in found
    assert ("missing_in_target", ("225",)) in found
    assert h_gaps["source_checksum"] != h_gaps["target_checksum"]


def test_one_worker_copies_every_partition(env):
    """A single worker used to copy only the first partition and then report the table as completed."""
    client, target = env["client"], env["target"]
    mid = client.post("/api/migrations", json={"name": "one-worker"}).json()["id"]
    for path, body in (("discover-schema", {"sync": True}), ("generate-ddl", {"sync": True}), ("ddl/approve", {}),
                       ("deploy-schema", {"sync": True})):
        assert client.post(f"/api/migrations/{mid}/{path}", json=body).status_code == 200
    r = client.post(f"/api/migrations/{mid}/bulk/start", json={"sync": True, "workers": 1, "partitions_per_table": 4})
    assert r.status_code == 200
    assert target.count("orders") == 60 and target.count("customers") == 25
