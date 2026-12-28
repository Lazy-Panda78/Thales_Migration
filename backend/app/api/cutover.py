"""Cutover Readiness, Checklist, Switchover & Rollback APIs."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.agents.cutover import CutoverAgent, update_manual_check
from app.api.deps import get_actor, get_migration_or_404, require_api_key
from app.connectors.factory import make_source, make_target
from app.db import get_db
from app.models import Migration
from app.orchestration.state_machine import InvalidStateTransition, transition
from app.services.events import latest_artifact

router = APIRouter(prefix="/api/migrations/{migration_id}/cutover", tags=["cutover"])


class ChecklistUpdateRequest(BaseModel):
    status: str = Field(..., pattern="^(pending|done|not_applicable)$")
    note: str | None = None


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
    return {
        "cutover_plan": plan.content if plan else None,
        "cutover_report": complete.content if complete else None,
        "rollback_report": rb.content if rb else None,
    }
