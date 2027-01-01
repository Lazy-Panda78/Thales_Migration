"""Cutover & Recovery Agent: readiness checks, checklist, guarded switchover, and reconciliation-based rollback."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.agents.validator import ValidationAgent
from app.config import get_settings
from app.connectors.base import SourceAdapter, TargetAdapter
from app.models import BulkTableProgress, Job, ManualCheck, Migration, utcnow
from app.services import cdc_managed
from app.services.cdc_monitor import get_cdc_status
from app.services.events import audit, latest_artifact, log_event, save_artifact

MANUAL_CHECKLIST_CATALOG: list[dict[str, str]] = [
    {
        "key": "maintenance_window_announced",
        "title": "Cutover window announced",
        "description": "Stakeholders notified and application maintenance window scheduled.",
    },
    {
        "key": "app_config_prepared",
        "title": "Application Spanner config staged",
        "description": "Target Cloud Spanner connection strings and switchover config verified in staging.",
    },
    {
        "key": "spanner_writes_guarded",
        "title": "Target write guard configured for observation window",
        "description": "Spanner writes are blocked or gated during observation so rollback to MySQL stays data-consistent.",
    },
    {
        "key": "rollback_plan_reviewed",
        "title": "Rollback & reconciliation procedure reviewed",
        "description": "Operator confirmed procedure: re-enable MySQL writes + inspect rollback reconciliation report.",
    },
]


def ensure_manual_checks(session: Session, migration_id: str) -> list[ManualCheck]:
    existing = {
        mc.key: mc
        for mc in session.scalars(select(ManualCheck).where(ManualCheck.migration_id == migration_id))
    }
    ordered: list[ManualCheck] = []
    for item in MANUAL_CHECKLIST_CATALOG:
        mc = existing.get(item["key"])
        if mc is None:
            mc = ManualCheck(migration_id=migration_id, key=item["key"], status="pending")
            session.add(mc)
            session.flush()
        ordered.append(mc)
    return ordered


def update_manual_check(
    session: Session, migration_id: str, key: str, status: str, actor: str, note: str | None = None
) -> ManualCheck:
    valid_keys = {c["key"] for c in MANUAL_CHECKLIST_CATALOG}
    if key not in valid_keys:
        raise ValueError(f"Unknown manual check '{key}'. Valid: {sorted(valid_keys)}")
    if status not in ("pending", "done", "not_applicable"):
        raise ValueError("status must be pending | done | not_applicable")
    ensure_manual_checks(session, migration_id)
    mc = session.scalar(
        select(ManualCheck).where(ManualCheck.migration_id == migration_id, ManualCheck.key == key)
    )
    assert mc is not None
    mc.status = status
    mc.note = note
    mc.updated_by = actor
    mc.updated_at = utcnow()
    audit(session, migration_id, actor, "manual_check_updated", {"key": key, "status": status, "note": note})
    return mc


class CutoverAgent:
    """Evaluates cutover readiness, executes switchover with write-freeze + final validation, and handles rollback."""

    def evaluate_readiness(self, session: Session, migration: Migration) -> dict[str, Any]:
        cfg = get_settings()
        now = utcnow()
        auto_checks: list[dict[str, Any]] = []
        blockers: list[str] = []

        # 1. Schema deployed
        deploy_art = latest_artifact(session, migration.id, "schema_deployment")
        ddl_art = latest_artifact(session, migration.id, "ddl")
        schema_ok = bool(deploy_art and deploy_art.content.get("verified"))
        auto_checks.append(
            {
                "key": "target_schema_deployed",
                "title": "Target Spanner schema deployed & verified",
                "passed": schema_ok,
                "required": True,
                "details": (
                    f"Deployed at {deploy_art.content.get('deployed_at')}" if deploy_art else "Schema deployment not recorded"
                ),
            }
        )
        if not schema_ok:
            blockers.append("Target schema deployment is not verified.")

        # 2. Bulk migration status
        progress_rows = list(
            session.scalars(select(BulkTableProgress).where(BulkTableProgress.migration_id == migration.id))
        )
        val_art = latest_artifact(session, migration.id, "validation_report")
        val_passed = bool(val_art and val_art.content.get("passed"))

        if progress_rows:
            completed_tables = sum(1 for p in progress_rows if p.status == "completed")
            bulk_ok = completed_tables == len(progress_rows)
            bulk_detail = f"{completed_tables}/{len(progress_rows)} tables completed"
        elif val_passed:
            # Support already-migrated datasets (e.g. migrated via external script before control plane adoption)
            bulk_ok = True
            bulk_detail = "Data pre-loaded externally and verified by validation"
        else:
            bulk_ok = False
            bulk_detail = "Bulk migration has not completed"

        auto_checks.append(
            {
                "key": "bulk_migration_complete",
                "title": "Historical bulk data loaded",
                "passed": bulk_ok,
                "required": True,
                "details": bulk_detail,
            }
        )
        if not bulk_ok:
            blockers.append("Bulk migration is not complete.")

        # 3. Data validation passed & fresh
        val_age_min: float | None = None
        val_fresh = False
        if val_art:
            ts = val_art.created_at
            ts_utc = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
            val_age_min = round((now - ts_utc).total_seconds() / 60.0, 1)
            val_fresh = val_age_min <= cfg.validation_max_age_minutes
        val_ok = val_passed and val_fresh
        auto_checks.append(
            {
                "key": "validation_passed",
                "title": "Multi-level data validation passed & fresh",
                "passed": val_ok,
                "required": True,
                "details": (
                    f"passed={val_passed}, discrepancies={val_art.content.get('total_discrepancies')}, age={val_age_min}m (max {cfg.validation_max_age_minutes}m)"
                    if val_art
                    else "No validation report found"
                ),
            }
        )
        if not val_ok:
            blockers.append("Fresh passing validation report is required.")

        # 4. CDC health & lag (read-only integration)
        cdc = get_cdc_status(session, migration.id)
        cdc_required = bool(migration.options.get("cdc_required_for_cutover", cfg.cdc_required_for_cutover))
        managed = cdc_managed.is_managed(session, migration.id)
        cdc_ok = bool(cdc["connected"] and cdc["lag_within_threshold"] and cdc["dlq_count"] == 0)
        if managed:  # the preparation check below replaces it
            cdc_required = False
        auto_checks.append(
            {
                "key": "cdc_healthy",
                "title": "CDC replication caught up & healthy",
                "passed": cdc_ok if cdc_required else True,
                "advisory_ok": cdc_ok,
                "required": cdc_required,
                "details": (
                    f"status={cdc['status']}, lag={cdc['lag_seconds']}s (max {cdc['max_lag_threshold_seconds']}s), dlq={cdc['dlq_count']}"
                    + ("" if cdc_required else " [CDC gate optional]")
                ),
            }
        )
        if cdc_required and not cdc_ok:
            blockers.append(f"CDC not ready (status={cdc['status']}, lag={cdc['lag_seconds']}s, dlq={cdc['dlq_count']}).")

        if managed:
            problem = cdc_managed.preparation_problem(session, migration.id)
            auto_checks.append(
                {
                    "key": "cdc_drained",
                    "title": "All source changes applied & verified (cutover preparation)",
                    "passed": problem is None,
                    "required": True,
                    "details": problem or "Every captured change is applied and the final validation passed",
                }
            )
            if problem:
                blockers.append(problem)

        # 5. No active conflicting jobs (continuous cdc_sync is expected before cutover)
        active_jobs = list(
            session.scalars(
                select(Job).where(
                    Job.migration_id == migration.id,
                    Job.type != "cdc_sync",
                    Job.status.in_(["queued", "running"]),
                )
            )
        )
        no_active_ok = len(active_jobs) == 0
        auto_checks.append(
            {
                "key": "no_active_jobs",
                "title": "No conflicting background jobs running",
                "passed": no_active_ok,
                "required": True,
                "details": f"{len(active_jobs)} active job(s)",
            }
        )
        if not no_active_ok:
            blockers.append(f"{len(active_jobs)} background job(s) still active.")

        # Manual checklist
        mc_rows = ensure_manual_checks(session, migration.id)
        catalog_map = {c["key"]: c for c in MANUAL_CHECKLIST_CATALOG}
        manual_items: list[dict[str, Any]] = []
        manual_pending = 0
        for mc in mc_rows:
            meta = catalog_map[mc.key]
            done = mc.status in ("done", "not_applicable")
            if not done:
                manual_pending += 1
            manual_items.append(
                {
                    "key": mc.key,
                    "title": meta["title"],
                    "description": meta["description"],
                    "status": mc.status,
                    "done": done,
                    "note": mc.note,
                    "updated_by": mc.updated_by,
                    "updated_at": mc.updated_at.isoformat() if mc.updated_at else None,
                }
            )
        if manual_pending > 0:
            blockers.append(f"{manual_pending} manual checklist item(s) still pending.")

        ready = len(blockers) == 0
        return {
            "evaluated_at": now.isoformat(),
            "migration_state": migration.state,
            "ready": ready,
            "blockers": blockers,
            "automated_checks": auto_checks,
            "manual_checks": manual_items,
            "cdc_snapshot": {
                "status": cdc["status"],
                "lag_seconds": cdc["lag_seconds"],
                "binlog_file": cdc["binlog_file"],
                "binlog_pos": cdc["binlog_pos"],
                "gtid_set": cdc["gtid_set"],
                "dlq_count": cdc["dlq_count"],
            },
            "ddl_checksum": ddl_art.checksum if ddl_art else None,
            "rollback_policy": {
                "mode": "write_guard_and_reconcile",
                "description": (
                    "MySQL stays retained in read-only mode during observation. Target Spanner writes must stay "
                    "blocked/guarded during observation; rollback re-enables MySQL writes and produces a target delta "
                    "reconciliation report (no reverse replication)."
                ),
            },
        }

    def execute_cutover(
        self,
        session: Session,
        migration: Migration,
        source: SourceAdapter,
        target: TargetAdapter,
        *,
        actor: str,
        freeze_source: bool = False,
        run_final_validation: bool = True,
        force: bool = False,
        reason: str | None = None,
    ) -> dict[str, Any]:
        readiness = self.evaluate_readiness(session, migration)
        if not readiness["ready"] and not force:
            raise ValueError(f"Cutover readiness failed: {'; '.join(readiness['blockers'])}")

        cfg = get_settings()
        drained = False
        if cdc_managed.is_managed(session, migration.id):
            problem = cdc_managed.preparation_problem(session, migration.id, source)
            if problem and not force:
                raise ValueError(problem)
            drained = problem is None
        ddl_art = latest_artifact(session, migration.id, "ddl")
        if ddl_art is None:
            raise ValueError("Cannot execute cutover without a DDL artifact.")

        source_frozen = False
        if freeze_source or cfg.cutover_auto_freeze_source:
            source.set_read_only(True)
            source_frozen = True
            log_event(migration.id, "INFO", "cutover", "Source database set to read_only=ON for cutover")

        final_binlog = source.binlog_position()
        cdc_final = get_cdc_status(session, migration.id)
        try:
            source_ro_now = source.is_read_only()
        except Exception:  # noqa: BLE001
            source_ro_now = source_frozen

        # Final validation against the frozen consistency boundary
        final_validation = None
        if drained:  # the preparation compared the data, and the source has not changed since
            val_art = latest_artifact(session, migration.id, "validation_report")
            final_validation = val_art.content if val_art else None
        elif run_final_validation:
            final_validation = ValidationAgent().run(
                migration.id,
                ddl_art.content,
                source,
                target,
                checks=["counts", "aggregates", "fk_orphans"],
            )
            save_artifact(session, migration.id, "validation_report", final_validation, status="final")
            if not final_validation["passed"] and not force:
                if source_frozen:
                    try:
                        source.set_read_only(False)
                    except Exception:  # noqa: BLE001
                        pass
                raise ValueError("Final pre-cutover validation failed; aborted cutover and restored source write access.")

        # Record baseline target counts for rollback reconciliation check
        baseline_counts = {
            t: target.count(t) for t in ddl_art.content.get("table_mappings", {}).keys()
        }

        plan = {
            "started_at": datetime.now(timezone.utc).isoformat(),
            "started_by": actor,
            "forced": force,
            "reason": reason,
            "source_frozen": source_frozen,
            "source_read_only_now": source_ro_now,
            "final_binlog_position": final_binlog,
            "final_cdc_status": {
                "status": cdc_final["status"],
                "lag_seconds": cdc_final["lag_seconds"],
                "binlog_file": cdc_final["binlog_file"],
                "binlog_pos": cdc_final["binlog_pos"],
            },
            "final_validation_passed": final_validation["passed"] if final_validation else None,
            "baseline_target_counts": baseline_counts,
            "next_steps": [
                "Switch application read/write traffic to Cloud Spanner.",
                "Monitor Spanner errors, latency, and data correctness during the observation window.",
                "Call POST /api/migrations/{id}/cutover/complete once observation succeeds, or /rollback if issues occur.",
            ],
        }
        save_artifact(session, migration.id, "cutover_plan", plan, status="approved")
        audit(session, migration.id, actor, "cutover_started", {"forced": force, "source_frozen": source_frozen})
        return plan

    def complete_cutover(self, session: Session, migration: Migration, *, actor: str, notes: str | None = None) -> dict[str, Any]:
        # Automatically stop any active continuous CDC job now that cutover is complete
        active_cdc = list(
            session.scalars(
                select(Job).where(
                    Job.migration_id == migration.id,
                    Job.type == "cdc_sync",
                    Job.status.in_(["queued", "running"]),
                )
            )
        )
        for cj in active_cdc:
            cj.stop_requested = True
            if cj.status == "queued":
                cj.status = "cancelled"
                cj.finished_at = utcnow()
        if active_cdc:
            log_event(
                migration.id,
                "INFO",
                "cutover",
                f"Cutover completed — automatically stopped {len(active_cdc)} active CDC job(s).",
                session=session,
            )

        plan_art = latest_artifact(session, migration.id, "cutover_plan")
        report = {
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "completed_by": actor,
            "notes": notes,
            "cutover_plan_version": plan_art.version if plan_art else None,
            "final_binlog_position": plan_art.content.get("final_binlog_position") if plan_art else None,
            "auto_stopped_cdc_jobs": len(active_cdc),
            "status": "COMPLETED",
        }
        save_artifact(session, migration.id, "cutover_report", report, status="final")
        audit(session, migration.id, actor, "cutover_completed", {"notes": notes, "auto_stopped_cdc_jobs": len(active_cdc)})
        return report

    def rollback(
        self,
        session: Session,
        migration: Migration,
        source: SourceAdapter,
        target: TargetAdapter,
        *,
        actor: str,
        reason: str,
        unfreeze_source: bool = True,
    ) -> dict[str, Any]:
        """Controlled rollback: detect any post-cutover writes on Spanner, optionally unfreeze MySQL, emit report."""
        plan_art = latest_artifact(session, migration.id, "cutover_plan")
        ddl_art = latest_artifact(session, migration.id, "ddl")
        baseline = (plan_art.content.get("baseline_target_counts") if plan_art else {}) or {}

        tables = list(baseline.keys()) or (list(ddl_art.content.get("table_mappings", {}).keys()) if ddl_art else [])
        reconciliation: list[dict[str, Any]] = []
        target_writes_detected = False

        for t in tables:
            src_cnt = source.count(t)
            tgt_cnt = target.count(t)
            base_cnt = baseline.get(t)
            delta_since_cutover = (tgt_cnt - base_cnt) if base_cnt is not None else (tgt_cnt - src_cnt)
            if delta_since_cutover != 0:
                target_writes_detected = True
            reconciliation.append(
                {
                    "table": t,
                    "source_count": src_cnt,
                    "baseline_target_count": base_cnt,
                    "current_target_count": tgt_cnt,
                    "delta_since_cutover": delta_since_cutover,
                    "needs_manual_reconciliation": delta_since_cutover != 0,
                }
            )

        stream_error = cdc_managed.resume_stream(session, migration)
        source_unfrozen = False
        unfreeze_error = None
        if unfreeze_source:
            try:
                if source.is_read_only():
                    source.set_read_only(False)
                    source_unfrozen = True
            except Exception as exc:  # noqa: BLE001
                unfreeze_error = str(exc)

        report = {
            "rolled_back_at": datetime.now(timezone.utc).isoformat(),
            "actor": actor,
            "reason": reason,
            "source_unfrozen": source_unfrozen,
            "unfreeze_error": unfreeze_error,
            "stream_resume_error": stream_error,
            "source_read_only_now": source.is_read_only(),
            "target_writes_detected": target_writes_detected,
            "safe_clean_rollback": not target_writes_detected,
            "reconciliation": reconciliation,
            "guidance": (
                "No post-cutover Spanner writes detected; MySQL is safe as system of record."
                if not target_writes_detected
                else "WARNING: Spanner row counts changed since cutover! Reconcile delta rows manually before discarding Spanner."
            ),
        }
        save_artifact(session, migration.id, "rollback_report", report, status="final")
        audit(
            session, migration.id, actor, "cutover_rolled_back",
            {"reason": reason, "safe_clean_rollback": report["safe_clean_rollback"], "source_unfrozen": source_unfrozen},
        )
        return report
