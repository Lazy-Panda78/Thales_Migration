"""Schema Discovery, Compatibility Assessment, DDL Generation & Deployment APIs."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.api.deps import get_actor, get_migration_or_404, require_api_key, serialize_job
from app.db import get_db
from app.models import Migration
from app.orchestration.jobs import dispatch_if_inline, enqueue_job, execute_job
from app.services.events import approve_artifact, audit, latest_artifact

router = APIRouter(prefix="/api/migrations/{migration_id}", tags=["schema"])


class DiscoverRequest(BaseModel):
    include_tables: list[str] | None = None
    exclude_tables: list[str] | None = None
    exact_counts: bool = False
    ddl_text: str | None = None  # optional offline discovery from pasted SQL DDL (any dialect)
    dialect: str | None = None  # mysql | postgres | sqlite | tsql | oracle | mariadb | bigquery | snowflake | auto
    sync: bool = True


class GenerateDDLRequest(BaseModel):
    tinyint1_as_bool: bool = False
    unsigned_bigint_as_numeric: bool = False
    synthetic_pk_for_keyless: bool = False
    emit_foreign_keys: bool = True
    emit_indexes: bool = True
    emit_checks: bool = True
    sync: bool = True


class ApproveFindingsRequest(BaseModel):
    finding_ids: list[str] | None = None  # None = approve all pending findings
    note: str | None = None


class DeploySchemaRequest(BaseModel):
    dry_run: bool = False
    auto_approve: bool = False
    defer_indexes: bool = False  # Fast Bulk Mode: create tables first, build secondary indexes after bulk load
    sync: bool = True


@router.post("/discover-schema", dependencies=[Depends(require_api_key)])
def discover_schema(
    body: DiscoverRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    body = body or DiscoverRequest()
    job = enqueue_job(
        db,
        mig.id,
        "discover_schema",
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


@router.get("/schema")
def get_schema_inventory(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    art = latest_artifact(db, mig.id, "schema_inventory")
    if art is None:
        raise HTTPException(status_code=404, detail="Schema has not been discovered yet.")
    return {"version": art.version, "checksum": art.checksum, "inventory": art.content}


@router.get("/compatibility")
def get_compatibility(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    art = latest_artifact(db, mig.id, "compatibility_report")
    if art is None:
        raise HTTPException(status_code=404, detail="Compatibility assessment has not run yet.")
    return {"version": art.version, "status": art.status, "approved_by": art.approved_by, "report": art.content}


@router.post("/compatibility/approve", dependencies=[Depends(require_api_key)])
def approve_compatibility(
    body: ApproveFindingsRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    art = latest_artifact(db, mig.id, "compatibility_report")
    if art is None:
        raise HTTPException(status_code=404, detail="No compatibility report to approve.")
    body = body or ApproveFindingsRequest()
    content = dict(art.content)
    findings = [dict(f) for f in content.get("findings", [])]
    ids = set(body.finding_ids) if body.finding_ids else None
    approved_count = 0
    for f in findings:
        if f.get("requires_approval") and (ids is None or f["id"] in ids):
            f["approved"] = True
            f["approved_by"] = actor
            approved_count += 1
    content["findings"] = findings
    pending = sum(1 for f in findings if f.get("requires_approval") and not f.get("approved"))
    summary = dict(content.get("summary", {}))
    summary["pending_approvals"] = pending
    summary["ready_for_ddl"] = pending == 0
    content["summary"] = summary
    art.content = content
    if pending == 0:
        approve_artifact(db, art, actor)
    audit(db, mig.id, actor, "compatibility_approved", {"approved_count": approved_count, "pending": pending, "note": body.note})
    db.commit()
    return {"version": art.version, "status": art.status, "pending_approvals": pending, "approved_count": approved_count}


@router.post("/generate-ddl", dependencies=[Depends(require_api_key)])
def generate_ddl(
    body: GenerateDDLRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    body = body or GenerateDDLRequest()
    job = enqueue_job(
        db,
        mig.id,
        "generate_ddl",
        params=body.model_dump(exclude={"sync"}),
        requested_by=actor,
    )
    db.commit()
    if body.sync:
        try:
            res = execute_job(job.id)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        db.expire_all()
        job = db.get(type(job), job.id)
        return {"job": serialize_job(job), "result": res}
    dispatch_if_inline(job.id)
    return {"job": serialize_job(job)}


@router.get("/ddl")
def get_ddl(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    format: str = Query(default="json", pattern="^(json|sql)$"),
):
    art = latest_artifact(db, mig.id, "ddl")
    if art is None:
        raise HTTPException(status_code=404, detail="DDL has not been generated yet.")
    if format == "sql":
        return PlainTextResponse(art.content.get("full_sql", ""), media_type="text/plain")
    return {
        "version": art.version,
        "status": art.status,
        "checksum": art.checksum,
        "approved_by": art.approved_by,
        "ddl": art.content,
    }


@router.post("/ddl/approve", dependencies=[Depends(require_api_key)])
def approve_ddl(
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    art = latest_artifact(db, mig.id, "ddl")
    if art is None:
        raise HTTPException(status_code=404, detail="No DDL artifact found.")
    approve_artifact(db, art, actor)
    audit(db, mig.id, actor, "ddl_approved", {"version": art.version, "checksum": art.checksum})
    db.commit()
    return {"version": art.version, "status": art.status, "approved_by": actor, "checksum": art.checksum}


@router.post("/deploy-schema", dependencies=[Depends(require_api_key)])
def deploy_schema(
    body: DeploySchemaRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    body = body or DeploySchemaRequest()
    job = enqueue_job(
        db,
        mig.id,
        "deploy_schema",
        params=body.model_dump(exclude={"sync"}),
        requested_by=actor,
    )
    db.commit()
    if body.sync:
        try:
            res = execute_job(job.id)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        db.expire_all()
        job = db.get(type(job), job.id)
        return {"job": serialize_job(job), "result": res}
    dispatch_if_inline(job.id)
    return {"job": serialize_job(job)}


@router.get("/deployment")
def get_deployment(mig: Migration = Depends(get_migration_or_404), db: Session = Depends(get_db)) -> dict[str, Any]:
    art = latest_artifact(db, mig.id, "schema_deployment")
    if art is None:
        raise HTTPException(status_code=404, detail="Schema has not been deployed yet.")
    return {"version": art.version, "deployment": art.content}
