"""Migration lifecycle, orchestration controls, observability logs/metrics/audit, and SSE live stream."""
from __future__ import annotations

import asyncio
import json
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.deps import get_actor, get_migration_or_404, require_api_key, serialize_job
from app.config import get_settings
from app.db import get_db, session_scope
from app.models import (
    Artifact,
    AuditEvent,
    BulkTableProgress,
    Job,
    LogEvent,
    MetricSample,
    Migration,
    StateTransition,
    utcnow,
)
from app.orchestration.jobs import dispatch_if_inline, enqueue_job, reclaim_stale_inline_jobs, request_stop_active_jobs
from app.orchestration.state_machine import InvalidStateTransition, transition
from app.services.cdc_monitor import get_cdc_status
from app.services.connection_store import get_effective_source_config, get_effective_target_config
from app.services.events import audit, latest_artifact

router = APIRouter(prefix="/api/migrations", tags=["migrations"])


class CreateMigrationRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    source_database: str | None = None
    target_instance: str | None = None
    target_database: str | None = None
    options: dict[str, Any] = Field(default_factory=dict)


class ReasonRequest(BaseModel):
    reason: str | None = None
    target_state: str | None = None


def _build_migration_snapshot(db: Session, mig: Migration) -> dict[str, Any]:
    transitions = list(
        db.scalars(
            select(StateTransition)
            .where(StateTransition.migration_id == mig.id)
            .order_by(StateTransition.id.desc())
            .limit(30)
        )
    )
    jobs = list(
        db.scalars(
            select(Job).where(Job.migration_id == mig.id).order_by(Job.created_at.desc()).limit(20)
        )
    )
    progress = list(
        db.scalars(
            select(BulkTableProgress)
            .where(BulkTableProgress.migration_id == mig.id)
            .order_by(BulkTableProgress.load_order.asc())
        )
    )
    total_rows = sum(p.total_rows for p in progress)
    copied_rows = sum(p.rows_copied for p in progress)
    overall_pct = round(copied_rows / total_rows * 100.0, 2) if total_rows > 0 else (
        100.0 if progress and all(p.status == "completed" for p in progress) else 0.0
    )

    # Fetch lightweight artifact metadata in ONE query (avoid transferring large JSONB contents over WAN)
    art_meta_rows = list(
        db.execute(
            select(
                Artifact.kind,
                Artifact.version,
                Artifact.status,
                Artifact.checksum,
                Artifact.approved_by,
                Artifact.created_at,
            )
            .where(Artifact.migration_id == mig.id)
            .order_by(Artifact.version.desc())
        )
    )
    artifacts_summary: dict[str, Any] = {}
    want_kinds = {
        "schema_inventory", "compatibility_report", "ddl", "schema_deployment",
        "bulk_summary", "cdc_summary", "validation_report", "cutover_plan",
        "cutover_report", "rollback_report",
    }
    for kind, version, status, checksum, approved_by, created_at in art_meta_rows:
        if kind in want_kinds and kind not in artifacts_summary:
            artifacts_summary[kind] = {
                "version": version,
                "status": status,
                "checksum": checksum,
                "approved_by": approved_by,
                "created_at": created_at.isoformat() if created_at else None,
            }

    cdc = get_cdc_status(db, mig.id, history_limit=20)
    val_art = latest_artifact(db, mig.id, "validation_report") if "validation_report" in artifacts_summary else None

    return {
        "id": mig.id,
        "name": mig.name,
        "source_database": mig.source_database,
        "target_instance": mig.target_instance,
        "target_database": mig.target_database,
        "state": mig.state,
        "paused_from_state": mig.paused_from_state,
        "options": mig.options,
        "created_at": mig.created_at.isoformat() if mig.created_at else None,
        "updated_at": mig.updated_at.isoformat() if mig.updated_at else None,
        "artifacts": artifacts_summary,
        "bulk": {
            "tables_total": len(progress),
            "tables_completed": sum(1 for p in progress if p.status == "completed"),
            "total_rows": total_rows,
            "rows_copied": copied_rows,
            "percent_complete": overall_pct,
            "total_retries": sum(p.retries for p in progress),
            "total_rejected": sum(p.rejected_rows for p in progress),
            "tables": [
                {
                    "table": p.table_name,
                    "status": p.status,
                    "total_rows": p.total_rows,
                    "rows_copied": p.rows_copied,
                    "pct": round(p.rows_copied / p.total_rows * 100.0, 2) if p.total_rows else (100.0 if p.status == "completed" else 0.0),
                    "rows_per_sec": p.rows_per_sec,
                    "eta_seconds": p.eta_seconds,
                    "batches": p.batches_committed,
                    "retries": p.retries,
                    "rejected": p.rejected_rows,
                    "last_error": p.last_error,
                }
                for p in progress
            ],
        },
        "validation": (
            {
                "passed": val_art.content.get("passed"),
                "validated_at": val_art.content.get("validated_at"),
                "total_discrepancies": val_art.content.get("total_discrepancies"),
                "summary": val_art.content.get("summary"),
            }
            if val_art
            else None
        ),
        "cdc": cdc,
        "jobs": [serialize_job(j) for j in jobs],
        "state_history": [
            {
                "from": t.from_state,
                "to": t.to_state,
                "actor": t.actor,
                "reason": t.reason,
                "at": t.created_at.isoformat() if t.created_at else None,
            }
            for t in reversed(transitions)
        ],
    }


@router.post("", status_code=201, dependencies=[Depends(require_api_key)])
def create_migration(
    body: CreateMigrationRequest,
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    src_cfg = get_effective_source_config(session=db)
    tgt_cfg = get_effective_target_config(session=db)
    mig = Migration(
        name=body.name,
        source_database=body.source_database or src_cfg["database"],
        target_instance=body.target_instance or tgt_cfg["instance"],
        target_database=body.target_database or tgt_cfg["database"],
        state="CREATED",
        options=body.options,
    )
    db.add(mig)
    db.flush()
    audit(db, mig.id, actor, "migration_created", {"name": mig.name, "source": mig.source_database, "target": mig.target_database})
    db.commit()
    return _build_migration_snapshot(db, mig)


@router.get("")
def list_migrations(db: Session = Depends(get_db)) -> list[dict[str, Any]]:
    rows = list(db.scalars(select(Migration).order_by(Migration.created_at.desc())))
    return [
        {
            "id": m.id,
            "name": m.name,
            "source_database": m.source_database,
            "target_instance": m.target_instance,
            "target_database": m.target_database,
            "state": m.state,
            "created_at": m.created_at.isoformat() if m.created_at else None,
            "updated_at": m.updated_at.isoformat() if m.updated_at else None,
        }
        for m in rows
    ]


@router.get("/{migration_id}")
def get_migration(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    return _build_migration_snapshot(db, mig)


@router.post("/{migration_id}/pause", dependencies=[Depends(require_api_key)])
def pause_migration(
    body: ReasonRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    stopped = request_stop_active_jobs(db, mig.id)
    try:
        transition(db, mig, "PAUSED", actor=actor, reason=(body.reason if body else None) or "Operator paused migration")
    except InvalidStateTransition as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    audit(db, mig.id, actor, "migration_paused", {"jobs_signalled": stopped})
    db.commit()
    return {"id": mig.id, "state": mig.state, "paused_from_state": mig.paused_from_state, "jobs_signalled": stopped}


@router.post("/{migration_id}/resume", dependencies=[Depends(require_api_key)])
def resume_migration(
    body: ReasonRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    if mig.state not in ("PAUSED", "FAILED", "NEEDS_ATTENTION"):
        raise HTTPException(status_code=409, detail=f"Migration is in state '{mig.state}', not paused/failed.")
    reclaim_stale_inline_jobs(db)
    restore_to = (body.target_state if body and body.target_state else None) or mig.paused_from_state or "TARGET_SCHEMA_READY"
    restarted_job = None
    if restore_to == "BULK_MIGRATION_RUNNING":
        conflict = db.scalar(
            select(Job).where(
                Job.migration_id == mig.id,
                Job.type.in_(["bulk_migration", "validate", "cdc_replay_dlq"]),
                Job.status.in_(["queued", "running"]),
            )
        )
        if conflict is not None:
            raise HTTPException(
                status_code=409,
                detail=f"Cannot resume bulk migration while {conflict.type} job {conflict.id} is {conflict.status}.",
            )
        for cj in db.scalars(
            select(Job).where(
                Job.migration_id == mig.id,
                Job.type == "cdc_sync",
                Job.status.in_(["queued", "running"]),
            )
        ):
            cj.stop_requested = True
            if cj.status == "queued":
                cj.status = "cancelled"
                cj.finished_at = utcnow()
        # Preserve previous bulk parameters and keep auto_cdc enabled when resuming from checkpoint
        prev_bulk = db.scalar(
            select(Job)
            .where(Job.migration_id == mig.id, Job.type == "bulk_migration")
            .order_by(Job.created_at.desc())
            .limit(1)
        )
        resume_params = dict(prev_bulk.params or {}) if prev_bulk else {}
        resume_params["reset_checkpoints"] = False
        resume_params["auto_cdc"] = bool(resume_params.get("auto_cdc", True))
        transition(db, mig, "TARGET_SCHEMA_READY", actor=actor, reason="Resuming bulk migration from checkpoint")
        job = enqueue_job(db, mig.id, "bulk_migration", params=resume_params, requested_by=actor)
        restarted_job = serialize_job(job)
    elif restore_to == "CDC_RUNNING":
        try:
            transition(db, mig, "CDC_RUNNING", actor=actor, reason=(body.reason if body else None) or "Operator resumed CDC replication")
        except InvalidStateTransition as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        existing_cdc = db.scalar(
            select(Job).where(
                Job.migration_id == mig.id,
                Job.type == "cdc_sync",
                Job.status.in_(["queued", "running"]),
                Job.stop_requested.is_(False),
            )
        )
        if existing_cdc is None:
            job = enqueue_job(
                db,
                mig.id,
                "cdc_sync",
                params={"from_current": False, "dry_run": False},
                requested_by=actor,
            )
            restarted_job = serialize_job(job)
    else:
        try:
            transition(db, mig, restore_to, actor=actor, reason=(body.reason if body else None) or "Operator resumed migration")
        except InvalidStateTransition as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    audit(db, mig.id, actor, "migration_resumed", {"restored_state": mig.state, "restarted_job": restarted_job["id"] if restarted_job else None})
    db.commit()
    if restarted_job:
        dispatch_if_inline(restarted_job["id"])
    return {"id": mig.id, "state": mig.state, "job": restarted_job}


@router.get("/{migration_id}/jobs")
def list_jobs(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> list[dict[str, Any]]:
    rows = list(db.scalars(select(Job).where(Job.migration_id == mig.id).order_by(Job.created_at.desc()).limit(50)))
    return [serialize_job(j) for j in rows]


@router.get("/{migration_id}/jobs/{job_id}")
def get_job(job_id: str, mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    job = db.get(Job, job_id)
    if job is None or job.migration_id != mig.id:
        raise HTTPException(status_code=404, detail="Job not found")
    return serialize_job(job)


@router.get("/{migration_id}/logs")
def get_logs(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    level: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
) -> list[dict[str, Any]]:
    q = select(LogEvent).where(LogEvent.migration_id == mig.id)
    if level:
        q = q.where(LogEvent.level == level.upper())
    rows = list(db.scalars(q.order_by(LogEvent.id.desc()).limit(limit)))
    return [
        {
            "id": r.id,
            "level": r.level,
            "source": r.source,
            "message": r.message,
            "data": r.data,
            "job_id": r.job_id,
            "at": r.created_at.isoformat() if r.created_at else None,
        }
        for r in reversed(rows)
    ]


@router.get("/{migration_id}/metrics")
def get_metrics(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    name: str | None = Query(default=None),
    limit: int = Query(default=200, ge=1, le=1000),
) -> list[dict[str, Any]]:
    q = select(MetricSample).where(MetricSample.migration_id == mig.id)
    if name:
        q = q.where(MetricSample.name == name)
    rows = list(db.scalars(q.order_by(MetricSample.id.desc()).limit(limit)))
    return [
        {
            "name": r.name,
            "value": r.value,
            "labels": r.labels,
            "at": r.created_at.isoformat() if r.created_at else None,
        }
        for r in reversed(rows)
    ]


@router.get("/{migration_id}/audit")
def get_audit(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> list[dict[str, Any]]:
    rows = list(
        db.scalars(select(AuditEvent).where(AuditEvent.migration_id == mig.id).order_by(AuditEvent.id.desc()).limit(100))
    )
    return [
        {
            "id": r.id,
            "actor": r.actor,
            "action": r.action,
            "details": r.details,
            "at": r.created_at.isoformat() if r.created_at else None,
        }
        for r in reversed(rows)
    ]


@router.get("/{migration_id}/stream")
async def stream_migration(migration_id: str, interval: float = Query(default=2.0, ge=0.5, le=15.0)):
    """Server-Sent Events stream pushing live migration snapshots + latest logs to the dashboard."""
    with session_scope() as s:
        if s.get(Migration, migration_id) is None:
            raise HTTPException(status_code=404, detail="Migration not found")

    async def event_gen():
        last_log_id = 0
        while True:
            try:
                with session_scope() as s:
                    mig = s.get(Migration, migration_id)
                    if mig is None:
                        break
                    snap = _build_migration_snapshot(s, mig)
                    logs = list(
                        s.scalars(
                            select(LogEvent)
                            .where(LogEvent.migration_id == migration_id, LogEvent.id > last_log_id)
                            .order_by(LogEvent.id.asc())
                            .limit(50)
                        )
                    )
                    if logs:
                        last_log_id = logs[-1].id
                    payload = {
                        "snapshot": snap,
                        "new_logs": [
                            {
                                "id": r.id,
                                "level": r.level,
                                "source": r.source,
                                "message": r.message,
                                "at": r.created_at.isoformat() if r.created_at else None,
                            }
                            for r in logs
                        ],
                    }
                yield f"event: update\ndata: {json.dumps(payload, default=str)}\n\n"
            except asyncio.CancelledError:
                break
            except Exception as exc:  # noqa: BLE001
                yield f"event: error\ndata: {json.dumps({'error': str(exc)})}\n\n"
            await asyncio.sleep(interval)

    return StreamingResponse(event_gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})
