"""Cutover Readiness, Checklist, Switchover & Rollback APIs."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.agents.cutover import CutoverAgent, update_manual_check
from app.api.deps import get_actor, get_migration_or_404, require_api_key, serialize_job
from app.connectors.factory import make_source, make_target
from app.db import get_db
from app.models import Job, Migration
from app.orchestration.jobs import dispatch_if_inline, enqueue_job, execute_job
from app.orchestration.state_machine import InvalidStateTransition, transition
from app.services import cdc_managed
from app.services.events import audit, latest_artifact

router = APIRouter(prefix="/api/migrations/{migration_id}/cutover", tags=["cutover"])


class ChecklistUpdateRequest(BaseModel):
    status: str = Field(..., pattern="^(pending|done|not_applicable)$")
    note: str | None = None


class CutoverPrepareRequest(BaseModel):
    freeze_source: bool = False  # set MySQL read_only; otherwise confirm with writes_stopped
    writes_stopped: bool = False
    quick: bool = False  # compare counts and sums instead of every row; recorded in the report
    sync: bool = False


class CutoverApproveRequest(BaseModel):
    freeze_source: bool = False
    run_final_validation: bool = True
    force: bool = False
    reason: str | None = None


class CutoverCompleteRequest(BaseModel):
    notes: str | None = None


class RollbackRequest(BaseModel):
    reason: str = Field(..., min_length=3)
    unfreeze_source: bool = True


@router.get("/readiness")
def cutover_readiness(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    res = CutoverAgent().evaluate_readiness(db, mig)
    db.commit()  # persists newly initialised manual checks if first call
    return res


@router.patch("/checklist/{key}", dependencies=[Depends(require_api_key)])
def patch_checklist(
    key: str,
    body: ChecklistUpdateRequest,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    try:
        mc = update_manual_check(db, mig.id, key, body.status, actor=actor, note=body.note)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    db.commit()
    return {
        "key": mc.key,
        "status": mc.status,
        "note": mc.note,
        "updated_by": mc.updated_by,
        "updated_at": mc.updated_at.isoformat() if mc.updated_at else None,
    }


@router.post("/prepare", status_code=202, dependencies=[Depends(require_api_key)])
def prepare_cutover(
    body: CutoverPrepareRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    """Drain managed CDC and compare the data while the source takes no writes. Required before /approve."""
    body = body or CutoverPrepareRequest()
    if not cdc_managed.is_managed(db, mig.id):
        raise HTTPException(status_code=409, detail="This migration has no managed change stream; use /cutover/approve.")
    if mig.state not in ("CDC_RUNNING", "CUTOVER_READY"):
        raise HTTPException(status_code=409, detail=f"Cannot prepare the cutover while the migration is {mig.state}.")
    if not body.freeze_source and not body.writes_stopped:
        raise HTTPException(status_code=422, detail="Set freeze_source, or confirm writes_stopped after stopping all writers.")
    conflict = db.scalar(
        select(Job).where(Job.migration_id == mig.id, Job.type != "cdc_sync", Job.status.in_(["queued", "running"]))
    )
    if conflict is not None:
        raise HTTPException(status_code=409, detail=f"{conflict.type} job {conflict.id} is {conflict.status}.")
    params = body.model_dump(exclude={"sync"})
    job = enqueue_job(db, mig.id, "cutover_prepare", params=params, requested_by=actor)
    audit(db, mig.id, actor, "cutover_prepare_requested", {"job_id": job.id, **params})
    db.commit()
    job_id = job.id
    if not body.sync:
        dispatch_if_inline(job_id)
        return {"job": serialize_job(job), "accepted": True}
    try:
        result = execute_job(job_id)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    db.expire_all()
    done = db.get(Job, job_id)
    return {"job": serialize_job(done) if done else {"id": job_id}, "result": result}


@router.post("/approve", dependencies=[Depends(require_api_key)])
def approve_cutover(
    body: CutoverApproveRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    body = body or CutoverApproveRequest()
    opts = {
        **dict(mig.options or {}),
        "source_database": mig.source_database,
        "target_instance": mig.target_instance,
        "target_database": mig.target_database,
    }
    src = make_source(opts)
    tgt = make_target(opts)
    try:
        plan = CutoverAgent().execute_cutover(
            db,
            mig,
            src,
            tgt,
            actor=actor,
            freeze_source=body.freeze_source,
            run_final_validation=body.run_final_validation,
            force=body.force,
            reason=body.reason,
        )
        transition(db, mig, "CUTOVER_IN_PROGRESS", actor=actor, reason=body.reason or "Cutover approved", force=body.force)
        db.commit()
        return {"state": mig.state, "plan": plan}
    except (ValueError, InvalidStateTransition) as exc:
        db.rollback()
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    finally:
        src.close()
        tgt.close()


@router.post("/complete", dependencies=[Depends(require_api_key)])
def complete_cutover(
    body: CutoverCompleteRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    if mig.state != "CUTOVER_IN_PROGRESS":
        raise HTTPException(status_code=409, detail=f"Migration must be in CUTOVER_IN_PROGRESS (current: {mig.state})")
    report = CutoverAgent().complete_cutover(db, mig, actor=actor, notes=body.notes if body else None)
    transition(db, mig, "COMPLETED", actor=actor, reason="Cutover completed after observation window")
    db.commit()
    return {"state": mig.state, "report": report}


@router.post("/rollback", dependencies=[Depends(require_api_key)])
def rollback_cutover(
    body: RollbackRequest,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    if mig.state == "COMPLETED":
        raise HTTPException(status_code=409, detail="Migration is already COMPLETED; rollback requires manual intervention.")
    opts = {
        **dict(mig.options or {}),
        "source_database": mig.source_database,
        "target_instance": mig.target_instance,
        "target_database": mig.target_database,
    }
    src = make_source(opts)
    tgt = make_target(opts)
    try:
        report = CutoverAgent().rollback(
            db, mig, src, tgt, actor=actor, reason=body.reason, unfreeze_source=body.unfreeze_source
        )
        transition(db, mig, "NEEDS_ATTENTION", actor=actor, reason=f"Rollback: {body.reason}", force=True)
        db.commit()
        return {"state": mig.state, "report": report}
    finally:
        src.close()
        tgt.close()


@router.get("/reports")
def cutover_reports(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    plan = latest_artifact(db, mig.id, "cutover_plan")
    complete = latest_artifact(db, mig.id, "cutover_report")
    rb = latest_artifact(db, mig.id, "rollback_report")
    drain = latest_artifact(db, mig.id, "cdc_drain")
    return {
        "cutover_preparation": drain.content if drain else None,
        "cutover_plan": plan.content if plan else None,
        "cutover_report": complete.content if complete else None,
        "rollback_report": rb.content if rb else None,
    }
