"""Event recording helpers: structured logs, metrics, audit trail, artifacts. Never log secrets or row values."""
from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.db import session_scope
from app.models import Artifact, AuditEvent, LogEvent, MetricSample, utcnow

logger = logging.getLogger("migration")

_LEVELS = {"DEBUG": logging.DEBUG, "INFO": logging.INFO, "WARNING": logging.WARNING, "ERROR": logging.ERROR}


def log_event(migration_id: str | None, level: str, source: str, message: str, job_id: str | None = None,
              data: dict[str, Any] | None = None, session: Session | None = None) -> None:
    logger.log(_LEVELS.get(level, logging.INFO), "[%s] %s %s", source, message, json.dumps(data, default=str) if data else "")
    ev = LogEvent(migration_id=migration_id, job_id=job_id, level=level, source=source, message=message[:4000], data=data)
    if session is not None:
        session.add(ev)
        return
    with session_scope() as s:
        s.add(ev)


def record_metric(migration_id: str, name: str, value: float, labels: dict[str, Any] | None = None,
                  session: Session | None = None) -> None:
    m = MetricSample(migration_id=migration_id, name=name, value=float(value), labels=labels)
    if session is not None:
        session.add(m)
        return
    with session_scope() as s:
        s.add(m)


def audit(session: Session, migration_id: str | None, actor: str, action: str, details: dict[str, Any] | None = None) -> None:
    session.add(AuditEvent(migration_id=migration_id, actor=actor, action=action, details=details or {}))
    log_event(migration_id, "INFO", "audit", f"{actor}: {action}", data=details, session=session)


def checksum_of(content: Any) -> str:
    return hashlib.sha256(json.dumps(content, sort_keys=True, default=str).encode()).hexdigest()


def save_artifact(session: Session, migration_id: str, kind: str, content: dict[str, Any], status: str = "draft",
                  job_id: str | None = None) -> Artifact:
    current = session.scalar(
        select(func.max(Artifact.version)).where(Artifact.migration_id == migration_id, Artifact.kind == kind)
    )
    art = Artifact(
        migration_id=migration_id, kind=kind, version=(current or 0) + 1, status=status,
        checksum=content.get("checksum") or checksum_of(content), content=content, job_id=job_id,
    )
    session.add(art)
    session.flush()
    return art


def latest_artifact(session: Session, migration_id: str, kind: str, status: str | None = None) -> Artifact | None:
    q = select(Artifact).where(Artifact.migration_id == migration_id, Artifact.kind == kind)
    if status:
        q = q.where(Artifact.status == status)
    return session.scalar(q.order_by(Artifact.version.desc()).limit(1))


def approve_artifact(session: Session, art: Artifact, actor: str) -> None:
    # supersede previously approved versions of the same kind
    for prev in session.scalars(
        select(Artifact).where(Artifact.migration_id == art.migration_id, Artifact.kind == art.kind,
                               Artifact.status == "approved", Artifact.id != art.id)
    ):
        prev.status = "superseded"
    art.status = "approved"
    art.approved_by = actor
    art.approved_at = utcnow()
