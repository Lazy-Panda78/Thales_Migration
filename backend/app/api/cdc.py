"""CDC lifecycle control, MySQL binlog readiness inspection, checkpoint & heartbeat APIs."""
from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.agents.cdc_agent import NOT_CONFIGURED, check_mysql_cdc_readiness
from app.agents.cdc_readiness import check_managed_cdc_readiness
from app.api.deps import get_actor, get_migration_or_404, require_api_key, serialize_job
from app.connectors.factory import can_replicate, make_cdc_pipeline, make_source, uses_managed_cdc
from app.db import get_db
from app.models import CdcDeadLetter, CdcIssue, CdcStream, Job, Migration, utcnow
from app.orchestration.jobs import dispatch_if_inline, enqueue_job, execute_job, reclaim_stale_inline_jobs
from app.services import cdc_ledger, cdc_managed, cdc_store, cdc_stream
from app.services.cdc_monitor import get_cdc_status, record_heartbeat
from app.services.events import audit, latest_artifact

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
    until_idle: bool = False  # managed CDC: stop once every available change file is applied
    sync: bool = False  # set true for bounded runs / tests (with max_events or until_idle)


class DeadLetterReplayRequest(BaseModel):
    ids: list[int] | None = Field(default=None, min_length=1, max_length=1000)  # default: every pending entry
    sync: bool = False


class DeadLetterDiscardRequest(BaseModel):
    reason: str = Field(min_length=3, max_length=1000)


class IssueResolveRequest(BaseModel):
    note: str = Field(min_length=3, max_length=1000)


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
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    """Inspect source MySQL binary logging variables and active binlog status."""
    src = make_source({**dict(mig.options or {}), "source_database": mig.source_database})
    try:
        if uses_managed_cdc(src):
            ddl = latest_artifact(db, mig.id, "ddl")
            return check_managed_cdc_readiness(src, ddl.content if ddl else None)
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
            Job.type.in_(["cdc_sync", "cdc_replay_dlq", "bulk_migration"]),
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
        raise HTTPException(status_code=409, detail=f"{conflict.type} job {conflict.id} is already {conflict.status}.")

    source = make_source(cdc_managed.migration_options(mig))
    try:
        if not can_replicate(source):
            raise HTTPException(status_code=409, detail=NOT_CONFIGURED)
    finally:
        source.close()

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


# ------------------------------------------------------------------------------ dead letters
@router.get("/dlq")
def list_dead_letters(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    status: Literal["pending", "replayed", "superseded", "discarded", "all"] = "pending",
    table: str | None = None,
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    """Changes the target rejected. Entries hold the row key and the error, never the row values."""
    stmt = select(CdcDeadLetter).where(CdcDeadLetter.migration_id == mig.id)
    if status != "all":
        stmt = stmt.where(CdcDeadLetter.status == status)
    if table:
        stmt = stmt.where(CdcDeadLetter.table_name == table)
    total = db.scalar(select(func.count()).select_from(stmt.subquery())) or 0
    rows = db.scalars(stmt.order_by(CdcDeadLetter.id.asc()).limit(limit).offset(offset))
    return {
        "pending": cdc_store.pending_count(db, mig.id),
        "total": total,
        "items": [cdc_store.serialize_dead_letter(r) for r in rows],
    }


@router.post("/dlq/replay", status_code=202, dependencies=[Depends(require_api_key)])
def replay_dead_letters(
    body: DeadLetterReplayRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    """Repair dead-lettered rows from the current source data. CDC must be stopped first."""
    req = body or DeadLetterReplayRequest()
    if mig.state in ("CUTOVER_IN_PROGRESS", "COMPLETED"):
        raise HTTPException(status_code=409, detail=f"Cannot replay dead letters while the migration is {mig.state}.")
    reclaim_stale_inline_jobs(db)
    conflict = db.scalar(
        select(Job).where(
            Job.migration_id == mig.id,
            Job.type.in_(["cdc_sync", "cdc_replay_dlq", "bulk_migration", "validate", "cutover_prepare"]),
            Job.status.in_(["queued", "running"]),
        )
    )
    if conflict is not None:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot replay dead letters while {conflict.type} job {conflict.id} is {conflict.status}.",
        )
    params = {"ids": req.ids} if req.ids is not None else {}
    job = enqueue_job(db, mig.id, "cdc_replay_dlq", params=params, requested_by=actor)
    audit(db, mig.id, actor, "cdc_dlq_replay_requested", {"job_id": job.id, **params})
    db.commit()
    job_id = job.id

    if req.sync:
        try:
            result = execute_job(job_id)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        db.expire_all()
        job = db.get(Job, job_id)
        return {"job": serialize_job(job) if job else {"id": job_id}, "result": result}

    dispatch_if_inline(job_id)
    return {"job": serialize_job(job), "accepted": True}


@router.post("/dlq/{entry_id}/discard", dependencies=[Depends(require_api_key)])
def discard_dead_letter(
    entry_id: int,
    body: DeadLetterDiscardRequest,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    """Accept that this row stays different on the target. Recorded in the audit log."""
    dl = db.get(CdcDeadLetter, entry_id)
    if dl is None or dl.migration_id != mig.id:
        raise HTTPException(status_code=404, detail=f"Dead letter {entry_id} not found")
    if dl.status != "pending":
        raise HTTPException(status_code=409, detail=f"Dead letter {entry_id} is already {dl.status}.")
    cdc_store.resolve(dl, "discarded", actor=actor, note=body.reason)
    audit(db, mig.id, actor, "cdc_dlq_discarded", {"id": dl.id, "table": dl.table_name, "reason": body.reason})
    db.commit()
    return cdc_store.serialize_dead_letter(dl)


# ------------------------------------------------------------------------------ managed stream
@router.get("/pipeline")
def cdc_pipeline(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    """State of the managed stream, its files, parked keys and open issues, as last recorded by the consumer."""
    return cdc_managed.describe(db, mig.id)


@router.post("/stream/{action}", dependencies=[Depends(require_api_key)])
def control_stream(
    action: Literal["pause", "resume"],
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    """Pause or resume the stream. A pause must stay shorter than the source keeps its binlogs."""
    row = db.get(CdcStream, mig.id)
    if row is None:
        raise HTTPException(status_code=404, detail="This migration has no managed change stream.")
    busy = db.scalar(
        select(Job.id).where(
            Job.migration_id == mig.id, Job.type == "cutover_prepare", Job.status.in_(["queued", "running"])
        )
    )
    if busy is not None:
        raise HTTPException(status_code=409, detail=f"cutover_prepare job {busy} controls the stream right now.")
    pipeline = make_cdc_pipeline(cdc_managed.migration_options(mig))
    try:
        getattr(pipeline.control, action)(row.stream_name)
        cdc_stream.refresh(db, mig.id, pipeline)
    except Exception as exc:  # noqa: BLE001
        db.rollback()
        raise HTTPException(status_code=502, detail=f"Datastream refused: {type(exc).__name__}: {exc}") from exc
    audit(db, mig.id, actor, f"cdc_stream_{action}", {"stream": row.stream_name})
    db.commit()
    return cdc_managed.describe(db, mig.id)


@router.get("/issues")
def list_issues(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    status: Literal["open", "resolved", "all"] = "open",
) -> dict[str, Any]:
    stmt = select(CdcIssue).where(CdcIssue.migration_id == mig.id)
    if status != "all":
        stmt = stmt.where(CdcIssue.status == status)
    return {"items": [cdc_ledger.serialize_issue(i) for i in db.scalars(stmt.order_by(CdcIssue.id))]}


@router.post("/issues/{issue_id}/resolve", dependencies=[Depends(require_api_key)])
def resolve_issue(
    issue_id: int,
    body: IssueResolveRequest,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    """Accept responsibility for an issue. A schema issue comes back while the schemas still differ."""
    issue = db.get(CdcIssue, issue_id)
    if issue is None or issue.migration_id != mig.id:
        raise HTTPException(status_code=404, detail=f"Issue {issue_id} not found")
    if issue.status != "open":
        raise HTTPException(status_code=409, detail=f"Issue {issue_id} is already resolved.")
    cdc_ledger.resolve_issue(issue, actor=actor, note=body.note)
    audit(db, mig.id, actor, "cdc_issue_resolved", {"id": issue.id, "table": issue.table_name, "note": body.note})
    db.commit()
    return cdc_ledger.serialize_issue(issue)
