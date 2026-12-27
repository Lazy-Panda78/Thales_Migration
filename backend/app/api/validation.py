"""Multi-level Data Validation APIs (schema, counts, aggregates, hashes, samples, FK orphans)."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.deps import get_actor, get_migration_or_404, require_api_key, serialize_job
from app.db import get_db
from app.models import Artifact, Migration
from app.orchestration.jobs import dispatch_if_inline, enqueue_job, execute_job
from app.services.events import latest_artifact

router = APIRouter(prefix="/api/migrations/{migration_id}/validation", tags=["validation"])


class ValidationRunRequest(BaseModel):
    checks: list[str] | None = Field(
        default=None,
        description="Subset of ['schema', 'counts', 'aggregates', 'hashes', 'samples', 'fk_orphans']",
    )
    tables: list[str] | None = None
    sample_size: int | None = Field(default=None, ge=1, le=5000)
    hash_chunk_size: int | None = Field(default=None, ge=100, le=50000)
    sync: bool = False


@router.post("/run", dependencies=[Depends(require_api_key)])
def run_validation(
    body: ValidationRunRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    body = body or ValidationRunRequest()
    if latest_artifact(db, mig.id, "ddl") is None:
        raise HTTPException(status_code=400, detail="Generate DDL before running validation.")
    job = enqueue_job(
        db,
        mig.id,
        "validate",
        params=body.model_dump(exclude={"sync"}),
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


@router.get("/latest")
def latest_validation(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    art = latest_artifact(db, mig.id, "validation_report")
    if art is None:
        raise HTTPException(status_code=404, detail="No validation report yet.")
    return {
        "version": art.version,
        "created_at": art.created_at.isoformat() if art.created_at else None,
        "report": art.content,
    }


@router.get("/history")
def validation_history(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> list[dict[str, Any]]:
    rows = list(
        db.scalars(
            select(Artifact)
            .where(Artifact.migration_id == mig.id, Artifact.kind == "validation_report")
            .order_by(Artifact.version.desc())
            .limit(20)
        )
    )
    return [
        {
            "version": a.version,
            "passed": a.content.get("passed"),
            "total_discrepancies": a.content.get("total_discrepancies"),
            "checks_run": a.content.get("checks_run"),
            "elapsed_seconds": a.content.get("elapsed_seconds"),
            "summary": a.content.get("summary"),
            "created_at": a.created_at.isoformat() if a.created_at else None,
        }
        for a in rows
    ]
