"""Bulk migration control & checkpoint/progress APIs."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.deps import get_actor, get_migration_or_404, require_api_key, serialize_job
from app.db import get_db
from app.models import BulkCheckpoint, BulkTableProgress, Job, Migration, utcnow
from app.orchestration.jobs import dispatch_if_inline, enqueue_job, execute_job, reclaim_stale_inline_jobs
from app.services.events import latest_artifact

router = APIRouter(prefix="/api/migrations/{migration_id}/bulk", tags=["bulk"])


class BulkStartRequest(BaseModel):
    tables: list[str] | None = None
    batch_size: int | None = Field(default=None, ge=1, le=50000)
    fetch_size: int | None = Field(default=None, ge=10, le=100000)
    workers: int | None = Field(default=None, ge=1, le=32)
    partitions_per_table: int | None = Field(default=None, ge=1, le=64)
    reset_checkpoints: bool = False
    remove_extra_rows: bool = False  # after the load, delete target rows that the source no longer has
    auto_cdc: bool = True
    sync: bool = False


@router.post("/start", dependencies=[Depends(require_api_key)])
def start_bulk(
    body: BulkStartRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    body = body or BulkStartRequest()
    if latest_artifact(db, mig.id, "ddl") is None:
        raise HTTPException(status_code=400, detail="Generate and deploy DDL before starting bulk migration.")

    reclaim_stale_inline_jobs(db)
    conflict = db.scalar(
        select(Job).where(
            Job.migration_id == mig.id,
            Job.type.in_(["bulk_migration", "validate", "cdc_replay_dlq", "cutover_prepare"]),
            Job.status.in_(["queued", "running"]),
        )
    )
    if conflict is not None:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot start bulk migration while {conflict.type} job {conflict.id} is {conflict.status}.",
        )

    # Gracefully stop any active CDC job before re-running bulk load so they do not contend on target writes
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

    params = body.model_dump(exclude={"sync"})
    # Only auto-launch continuous background CDC on async runs (keeps synchronous tests deterministic)
    params["auto_cdc"] = bool(body.auto_cdc and not body.sync)
    job = enqueue_job(
        db,
        mig.id,
        "bulk_migration",
        params=params,
        requested_by=actor,
    )
    db.commit()
    if body.sync:
        try:
            res = execute_job(job.id)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        db.expire_all()
        job = db.get(type(job), job.id)
        return {"job": serialize_job(job), "result": res}
    dispatch_if_inline(job.id)
    return {"job": serialize_job(job)}


@router.get("/status")
def bulk_status(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    progress = list(
        db.scalars(
            select(BulkTableProgress)
            .where(BulkTableProgress.migration_id == mig.id)
            .order_by(BulkTableProgress.load_order.asc())
        )
    )
    checkpoints = list(
        db.scalars(
            select(BulkCheckpoint)
            .where(BulkCheckpoint.migration_id == mig.id)
            .order_by(BulkCheckpoint.table_name.asc(), BulkCheckpoint.partition_id.asc())
        )
    )
    cp_by_table: dict[str, list[dict[str, Any]]] = {}
    for cp in checkpoints:
        cp_by_table.setdefault(cp.table_name, []).append(
            {
                "partition_id": cp.partition_id,
                "lower_bound": cp.lower_bound,
                "upper_bound": cp.upper_bound,
                "last_pk": cp.last_pk,
                "rows_copied": cp.rows_copied,
                "status": cp.status,
                "updated_at": cp.updated_at.isoformat() if cp.updated_at else None,
            }
        )

    total_rows = sum(p.total_rows for p in progress)
    copied_rows = sum(p.rows_copied for p in progress)
    pct = round(copied_rows / total_rows * 100.0, 2) if total_rows > 0 else (
        100.0 if progress and all(p.status == "completed" for p in progress) else 0.0
    )
    summary_art = latest_artifact(db, mig.id, "bulk_summary")

    return {
        "migration_id": mig.id,
        "state": mig.state,
        "total_rows": total_rows,
        "rows_copied": copied_rows,
        "percent_complete": pct,
        "total_retries": sum(p.retries for p in progress),
        "total_rejected": sum(p.rejected_rows for p in progress),
        "last_run_summary": summary_art.content if summary_art else None,
        "tables": [
            {
                "table": p.table_name,
                "load_order": p.load_order,
                "status": p.status,
                "total_rows": p.total_rows,
                "rows_copied": p.rows_copied,
                "bytes_copied": p.bytes_copied,
                "pct": round(p.rows_copied / p.total_rows * 100.0, 2) if p.total_rows else (100.0 if p.status == "completed" else 0.0),
                "batches_committed": p.batches_committed,
                "retries": p.retries,
                "rejected_rows": p.rejected_rows,
                "rows_per_sec": p.rows_per_sec,
                "eta_seconds": p.eta_seconds,
                "last_error": p.last_error,
                "started_at": p.started_at.isoformat() if p.started_at else None,
                "finished_at": p.finished_at.isoformat() if p.finished_at else None,
                "checkpoints": cp_by_table.get(p.table_name, []),
            }
            for p in progress
        ],
    }
