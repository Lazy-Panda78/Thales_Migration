"""Read-only CDC status & lag monitor.

CDC itself is owned by the CDC team (e.g. cdc_sync.py or Debezium + Kafka). This service:
1. Accepts lightweight heartbeats pushed to POST /api/migrations/{id}/cdc/heartbeat.
2. Optionally reads a shared JSON checkpoint file if CDC_CHECKPOINT_FILE is configured.
3. Exposes unified status, lag, throughput, DLQ count, and checkpoint info for the Dashboard & Cutover Agent.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import CdcHeartbeat, Job, utcnow
from app.services import cdc_store
from app.services.events import record_metric


def record_heartbeat(session: Session, migration_id: str, payload: dict[str, Any]) -> CdcHeartbeat:
    last_event_at = payload.get("last_event_at")
    if isinstance(last_event_at, str):
        try:
            last_event_at = datetime.fromisoformat(last_event_at.replace("Z", "+00:00"))
        except ValueError:
            last_event_at = None

    hb = CdcHeartbeat(
        migration_id=migration_id,
        connector=payload.get("connector") or "binlog-direct",
        status=payload.get("status") or "running",
        binlog_file=payload.get("binlog_file"),
        binlog_pos=payload.get("binlog_pos"),
        gtid_set=payload.get("gtid_set"),
        last_event_at=last_event_at,
        lag_seconds=payload.get("lag_seconds"),
        events_applied=int(payload.get("events_applied") or 0),
        events_per_sec=payload.get("events_per_sec"),
        errors=int(payload.get("errors") or 0),
        dlq_count=int(payload.get("dlq_count") or 0),
        tables=payload.get("tables"),
        checkpoint=payload.get("checkpoint"),
    )
    session.add(hb)
    session.flush()

    if hb.lag_seconds is not None:
        record_metric(migration_id, "cdc_lag_seconds", float(hb.lag_seconds), session=session)
    if hb.events_per_sec is not None:
        record_metric(migration_id, "cdc_events_per_sec", float(hb.events_per_sec), session=session)
    return hb


def _read_checkpoint_file() -> dict[str, Any] | None:
    path = get_settings().cdc_checkpoint_file
    if not path or not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        mtime = datetime.fromtimestamp(os.path.getmtime(path), tz=timezone.utc)
        return {"data": data, "mtime": mtime, "path": path}
    except Exception:  # noqa: BLE001
        return None


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _dlq_count(latest: CdcHeartbeat, pending: int) -> int:
    if (latest.checkpoint or {}).get("durable"):
        return pending  # replay and discard change the durable count after the last heartbeat
    return max(pending, latest.dlq_count)


def get_cdc_status(session: Session, migration_id: str, history_limit: int = 30) -> dict[str, Any]:
    cfg = get_settings()
    now = utcnow()
    rows = list(
        session.scalars(
            select(CdcHeartbeat)
            .where(CdcHeartbeat.migration_id == migration_id)
            .order_by(CdcHeartbeat.created_at.desc())
            .limit(history_limit)
        )
    )
    latest = rows[0] if rows else None
    file_cp = _read_checkpoint_file()
    active_job = session.scalar(
        select(Job)
        .where(
            Job.migration_id == migration_id,
            Job.type == "cdc_sync",
            Job.status.in_(["queued", "running"]),
        )
        .order_by(Job.created_at.desc())
        .limit(1)
    )
    # Dead letters are durable; a heartbeat can also carry the count of an external connector, so report the larger.
    pending_dlq = cdc_store.pending_count(session, migration_id)
    active_job_info = (
        {"id": active_job.id, "status": active_job.status, "started_at": active_job.started_at.isoformat() if active_job.started_at else None}
        if active_job
        else None
    )

    # Prefer whichever source is fresher (DB heartbeat vs shared checkpoint file)
    latest_ts = _as_utc(latest.created_at) if latest else None
    use_file = file_cp is not None and (latest_ts is None or file_cp["mtime"] > latest_ts)

    if use_file and file_cp is not None:
        d = file_cp["data"]
        age = max(0.0, (now - file_cp["mtime"]).total_seconds())
        lag = d.get("lag_seconds")
        stale = age > cfg.cdc_heartbeat_stale_seconds
        return {
            "source": "checkpoint_file",
            "checkpoint_file": file_cp["path"],
            "connected": not stale,
            "stale": stale,
            "heartbeat_age_seconds": round(age, 1),
            "connector": d.get("connector", "binlog-direct"),
            "status": "stale" if stale else d.get("status", "running"),
            "binlog_file": d.get("binlog_file") or d.get("log_file"),
            "binlog_pos": d.get("binlog_pos") or d.get("log_pos"),
            "gtid_set": d.get("gtid_set"),
            "lag_seconds": lag,
            "lag_within_threshold": lag is not None and float(lag) <= cfg.cdc_max_lag_seconds,
            "max_lag_threshold_seconds": cfg.cdc_max_lag_seconds,
            "events_applied": int(d.get("events_applied", 0)),
            "events_per_sec": d.get("events_per_sec"),
            "errors": int(d.get("errors", 0)),
            "dlq_count": max(pending_dlq, int(d.get("dlq_count", 0))),
            "tables": d.get("tables") or {},
            "checkpoint": d,
            "active_job": active_job_info,
            "updated_at": file_cp["mtime"].isoformat(),
            "history": [],
        }

    if latest is None:
        return {
            "source": "none",
            "connected": False,
            "stale": True,
            "heartbeat_age_seconds": None,
            "connector": None,
            "status": "no_data",
            "binlog_file": None,
            "binlog_pos": None,
            "gtid_set": None,
            "lag_seconds": None,
            "lag_within_threshold": False,
            "max_lag_threshold_seconds": cfg.cdc_max_lag_seconds,
            "events_applied": 0,
            "events_per_sec": None,
            "errors": 0,
            "dlq_count": pending_dlq,
            "tables": {},
            "checkpoint": None,
            "active_job": active_job_info,
            "updated_at": None,
            "note": "No CDC heartbeats received yet. Start integrated CDC via POST /api/migrations/{id}/cdc/start, push heartbeats to /cdc/heartbeat, or set CDC_CHECKPOINT_FILE.",
            "history": [],
        }

    age = max(0.0, (now - _as_utc(latest.created_at)).total_seconds())  # type: ignore[operator]
    stale = age > cfg.cdc_heartbeat_stale_seconds
    max_lag = cfg.cdc_managed_max_lag_seconds if latest.connector == "datastream" else cfg.cdc_max_lag_seconds
    lag_ok = latest.lag_seconds is not None and latest.lag_seconds <= max_lag

    return {
        "source": "heartbeat_api",
        "connected": not stale and latest.status in ("running", "caught_up"),
        "stale": stale,
        "heartbeat_age_seconds": round(age, 1),
        "connector": latest.connector,
        "status": "stale" if stale else latest.status,
        "binlog_file": latest.binlog_file,
        "binlog_pos": latest.binlog_pos,
        "gtid_set": latest.gtid_set,
        "last_event_at": _as_utc(latest.last_event_at).isoformat() if latest.last_event_at else None,
        "lag_seconds": latest.lag_seconds,
        "lag_within_threshold": lag_ok,
        "max_lag_threshold_seconds": max_lag,
        "events_applied": latest.events_applied,
        "events_per_sec": latest.events_per_sec,
        "errors": latest.errors,
        "dlq_count": _dlq_count(latest, pending_dlq),
        "tables": latest.tables or {},
        "checkpoint": latest.checkpoint,
        "active_job": active_job_info,
        "updated_at": _as_utc(latest.created_at).isoformat() if latest.created_at else None,
        "history": [
            {
                "t": _as_utc(r.created_at).isoformat() if r.created_at else None,
                "lag_seconds": r.lag_seconds,
                "events_per_sec": r.events_per_sec,
                "events_applied": r.events_applied,
                "dlq_count": r.dlq_count,
                "status": r.status,
            }
            for r in reversed(rows)
        ],
    }
