"""Shared API dependencies (auth guard, actor extraction, 404 helpers)."""
from __future__ import annotations

import secrets
from typing import Any

from fastapi import Depends, Header, HTTPException
from sqlalchemy.orm import Session

from app.config import get_settings
from app.db import get_db
from app.models import Migration


def get_actor(x_actor: str | None = Header(default=None)) -> str:
    return (x_actor or "operator").strip()[:100] or "operator"


def require_api_key(x_api_key: str | None = Header(default=None)) -> None:
    expected = get_settings().api_key
    if expected is None or not expected.get_secret_value().strip():
        return
    if not x_api_key or not secrets.compare_digest(x_api_key, expected.get_secret_value().strip()):
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key header")


def get_migration_or_404(migration_id: str, db: Session = Depends(get_db)) -> Migration:
    mig = db.get(Migration, migration_id)
    if mig is None:
        raise HTTPException(status_code=404, detail=f"Migration '{migration_id}' not found")
    return mig


def serialize_job(job: Any) -> dict[str, Any]:
    return {
        "id": job.id,
        "migration_id": job.migration_id,
        "type": job.type,
        "status": job.status,
        "params": job.params,
        "result": job.result,
        "error": job.error,
        "attempts": job.attempts,
        "max_attempts": job.max_attempts,
        "stop_requested": job.stop_requested,
        "requested_by": job.requested_by,
        "worker_id": job.worker_id,
        "created_at": job.created_at.isoformat() if job.created_at else None,
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "finished_at": job.finished_at.isoformat() if job.finished_at else None,
        "heartbeat_at": job.heartbeat_at.isoformat() if job.heartbeat_at else None,
    }
