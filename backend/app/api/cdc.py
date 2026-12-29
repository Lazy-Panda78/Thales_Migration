"""CDC lifecycle control, MySQL binlog readiness inspection, checkpoint & heartbeat APIs."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.agents.cdc_agent import check_mysql_cdc_readiness
from app.api.deps import get_actor, get_migration_or_404, require_api_key, serialize_job
from app.connectors.factory import make_source
from app.db import get_db
from app.models import Job, Migration, utcnow
from app.orchestration.jobs import dispatch_if_inline, enqueue_job, execute_job, reclaim_stale_inline_jobs
from app.services.cdc_monitor import get_cdc_status, record_heartbeat
from app.services.events import audit

router = APIRouter(prefix="/api/migrations/{migration_id}/cdc", tags=["cdc"])


class CdcStartRequest(BaseModel):
    from_current: bool = False
    log_file: str | None = None
    log_pos: int | None = Field(default=None, ge=0)
    server_id: int | None = Field(default=None, ge=1)
    tables: list[str] | None = None
    dry_run: bool = False
    max_events: int | None = Field(default=None, ge=1)
    checkpoint_file: str | None = None
    sync: bool = False  # set true for bounded runs / tests (with max_events)


class CdcHeartbeatRequest(BaseModel):
    connector: str = "binlog-direct"
    status: str = "running"  # running | paused | degraded | error | caught_up
    binlog_file: str | None = None
    binlog_pos: int | None = None
    gtid_set: str | None = None
    last_event_at: str | None = None
    lag_seconds: float | None = Field(default=None, ge=0.0)
    events_applied: int = Field(default=0, ge=0)
    events_per_sec: float | None = Field(default=None, ge=0.0)
    errors: int = Field(default=0, ge=0)
    dlq_count: int = Field(default=0, ge=0)
    tables: dict[str, Any] | None = None
    checkpoint: dict[str, Any] | None = None


@router.get("/status")
def cdc_status(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    history_limit: int = Query(default=30, ge=1, le=200),
) -> dict[str, Any]:
    return get_cdc_status(db, mig.id, history_limit=history_limit)


@router.get("/readiness")
def cdc_readiness(
    mig: Migration = Depends(get_migration_or_404),
) -> dict[str, Any]:
    """Inspect source MySQL binary logging variables and active binlog status."""
    src = make_source({**dict(mig.options or {}), "source_database": mig.source_database})
    try:
        return check_mysql_cdc_readiness(src)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"MySQL CDC readiness check failed: {exc}") from exc
    finally:
        src.close()


@router.get("/checkpoint")
def cdc_checkpoint(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    st = get_cdc_status(db, mig.id, history_limit=1)
    return {
        "source": st["source"],
        "status": st["status"],
        "binlog_file": st["binlog_file"],
        "binlog_pos": st["binlog_pos"],
        "gtid_set": st["gtid_set"],
        "updated_at": st["updated_at"],
        "checkpoint": st["checkpoint"],
    }


@router.post("/start", status_code=202, dependencies=[Depends(require_api_key)])
def start_cdc(
    body: CdcStartRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    req = body or CdcStartRequest()
    if mig.state == "COMPLETED":
        raise HTTPException(status_code=409, detail="Cannot start CDC on a COMPLETED migration.")

    reclaim_stale_inline_jobs(db)
    if mig.state == "BULK_MIGRATION_RUNNING":
        raise HTTPException(
            status_code=409,
            detail="Cannot start CDC while bulk migration is running; CDC will auto-start upon bulk completion.",
        )
    conflict = db.scalar(
        select(Job).where(
            Job.migration_id == mig.id,
            Job.type.in_(["cdc_sync", "bulk_migration"]),
            Job.status.in_(["queued", "running"]),
            Job.stop_requested.is_(False),
        )
    )
    if conflict is not None:
        if conflict.type == "bulk_migration":
            raise HTTPException(
                status_code=409,
                detail=f"Cannot start CDC while bulk_migration job {conflict.id} is {conflict.status}; CDC will auto-start upon completion.",
            )
        raise HTTPException(status_code=409, detail=f"CDC job {conflict.id} is already {conflict.status}.")

    params = req.model_dump(exclude={"sync"}, exclude_none=True)
    job = enqueue_job(db, mig.id, "cdc_sync", params=params, requested_by=actor)
    audit(db, mig.id, actor, "cdc_started", {"job_id": job.id, **params})
    db.commit()
    job_id = job.id

    if req.sync:
        try:
            result = execute_job(job_id)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        db.expire_all()
        job = db.get(Job, job_id)
        return {"job": serialize_job(job) if job else {"id": job_id}, "result": result}

    dispatch_if_inline(job_id)
    return {"job": serialize_job(job), "accepted": True}


@router.post("/stop", dependencies=[Depends(require_api_key)])
def stop_cdc(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    active = list(
        db.scalars(
            select(Job).where(
                Job.migration_id == mig.id,
                Job.type == "cdc_sync",
                Job.status.in_(["queued", "running"]),
            )
        )
    )
    stopped_ids: list[str] = []
    for j in active:
        j.stop_requested = True
        stopped_ids.append(j.id)
        if j.status == "queued":
            j.status = "cancelled"
            j.finished_at = utcnow()
    audit(db, mig.id, actor, "cdc_stop_requested", {"jobs": stopped_ids})
    db.commit()
    return {"stopped_jobs": stopped_ids, "count": len(stopped_ids)}


@router.post("/heartbeat", status_code=202, dependencies=[Depends(require_api_key)])
def ingest_cdc_heartbeat(
    body: CdcHeartbeatRequest,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    hb = record_heartbeat(db, mig.id, body.model_dump())
    db.commit()
    return {
        "accepted": True,
        "id": hb.id,
        "status": hb.status,
        "lag_seconds": hb.lag_seconds,
        "recorded_at": hb.created_at.isoformat() if hb.created_at else None,
    }
