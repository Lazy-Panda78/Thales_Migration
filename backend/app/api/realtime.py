"""Neon Realtime API endpoints: public config (never exposes secret) and per-migration live-SQL sealing."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from app.api.deps import get_migration_or_404
from app.config import get_settings
from app.models import Migration
from app.services.neon_realtime import STREAM_QUERIES, is_realtime_enabled, seal_migration_stream

router = APIRouter(prefix="/api/migrations/{migration_id}/realtime", tags=["realtime"])


class SealStreamRequest(BaseModel):
    stream: str = Field(..., description="One of: migration, bulk, jobs, logs, state_history")


@router.get("/config")
def realtime_config(mig: Migration = Depends(get_migration_or_404)) -> dict[str, Any]:
    cfg = get_settings()
    enabled = is_realtime_enabled()
    return {
        "enabled": enabled,
        "migration_id": mig.id,
        "url": cfg.neon_realtime_url if enabled else None,
        "database": cfg.neon_realtime_db if enabled else None,
        "streams": sorted(STREAM_QUERIES.keys()),
    }


@router.post("/seal")
def seal_stream(
    body: SealStreamRequest,
    mig: Migration = Depends(get_migration_or_404),
) -> dict[str, Any]:
    if not is_realtime_enabled():
        raise HTTPException(status_code=503, detail="Neon Realtime is not configured on this server.")
    try:
        return seal_migration_stream(mig.id, body.stream)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
