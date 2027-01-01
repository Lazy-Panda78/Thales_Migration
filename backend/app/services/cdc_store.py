"""Durable CDC state: the bulk-load start boundary, replication checkpoints and dead letters.

Functions take an open session so callers decide what commits together. The CDC agent stores a checkpoint and the dead
letters found on the way to it in one database transaction, so neither can exist without the other.
"""
from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.agents.values import jsonable
from app.models import Artifact, BulkCheckpoint, CdcCheckpoint, CdcDeadLetter, CdcHeartbeat, utcnow
from app.services.events import latest_artifact, save_artifact

BOUNDARY_KIND = "bulk_start_boundary"


# ------------------------------------------------------------------------------ bulk start boundary
def ensure_bulk_boundary(
    session: Session, migration_id: str, current: dict[str, Any] | None, *, restart: bool, job_id: str | None = None
) -> dict[str, Any] | None:
    """Return the binlog position CDC must start from, recording it before the first row is copied.

    The first recorded position wins. Rows copied by an earlier run may have changed since, so a resumed run must not
    replace it with a later one. Only a full restart, which recopies every row, may set a new boundary.
    """
    existing = latest_artifact(session, migration_id, BOUNDARY_KIND)
    if existing is not None and not restart:
        return existing.content.get("binlog")

    if restart:
        # Everything is copied again, so replication must restart from the new boundary, not the old checkpoint.
        old = session.get(CdcCheckpoint, migration_id)
        if old is not None:
            session.delete(old)

    boundary = current
    origin = "captured"
    if existing is None and not restart:
        # Upgrade path: this migration started loading before boundaries were recorded separately.
        oldest = session.scalar(
            select(Artifact)
            .where(Artifact.migration_id == migration_id, Artifact.kind == "bulk_summary")
            .order_by(Artifact.version.asc())
            .limit(1)
        )
        started = session.scalar(
            select(BulkCheckpoint.id).where(BulkCheckpoint.migration_id == migration_id).limit(1)
        )
        if oldest is not None:
            boundary, origin = (oldest.content or {}).get("started_binlog"), "first_bulk_summary"
        elif started is not None:
            boundary, origin = None, "unknown_earlier_run"
    save_artifact(
        session, migration_id, BOUNDARY_KIND, {"binlog": boundary, "origin": origin}, status="final", job_id=job_id
    )
    return boundary


@dataclass(frozen=True)
class BulkBoundary:
    """``recorded`` is False when no bulk load has run here (for example, data loaded by another tool)."""

    recorded: bool
    binlog: dict[str, Any] | None
    recorded_at: datetime | None = None
    version: int = 0


def load_bulk_boundary(session: Session, migration_id: str) -> BulkBoundary:
    art = latest_artifact(session, migration_id, BOUNDARY_KIND)
    if art is not None:
        return BulkBoundary(True, art.content.get("binlog"), art.created_at, art.version)
    oldest = session.scalar(
        select(Artifact)
        .where(Artifact.migration_id == migration_id, Artifact.kind == "bulk_summary")
        .order_by(Artifact.version.asc())
        .limit(1)
    )
    if oldest is not None:
        return BulkBoundary(True, (oldest.content or {}).get("started_binlog"))
    return BulkBoundary(False, None)


def version_scope(session: Session, migration_id: str) -> str:
    """Row versions are only comparable since the last full load; that load may have moved to another server."""
    return f"{migration_id}:{load_bulk_boundary(session, migration_id).version}"


# ------------------------------------------------------------------------------ checkpoints
def load_checkpoint(session: Session, migration_id: str) -> tuple[str, int, str | None] | None:
    cp = session.get(CdcCheckpoint, migration_id)
    return (cp.log_file, cp.log_pos, cp.gtid_set) if cp is not None else None


def load_heartbeat_position(session: Session, migration_id: str) -> tuple[str, int, str | None] | None:
    """Newest position reported by an external connector or by a version that had no checkpoint table.

    Dry runs are ignored because they never wrote to the target, and so are heartbeats of the current agent, whose
    checkpoint table is authoritative. So are heartbeats older than the recorded bulk
    boundary, because a later load may have replaced the data they describe.
    """
    stmt = select(CdcHeartbeat).where(
        CdcHeartbeat.migration_id == migration_id,
        CdcHeartbeat.binlog_file.is_not(None),
        CdcHeartbeat.binlog_pos.is_not(None),
    )
    art = latest_artifact(session, migration_id, BOUNDARY_KIND)
    if art is not None:
        stmt = stmt.where(CdcHeartbeat.created_at > art.created_at)
    rows = session.scalars(stmt.order_by(CdcHeartbeat.id.desc()))
    for hb in rows:
        info = hb.checkpoint or {}
        if not info.get("dry_run") and not info.get("durable"):
            return str(hb.binlog_file), int(hb.binlog_pos or 0), hb.gtid_set
    return None


def save_checkpoint(session: Session, migration_id: str, log_file: str, log_pos: int, gtid_set: str | None) -> None:
    cp = session.get(CdcCheckpoint, migration_id)
    if cp is None:
        session.add(CdcCheckpoint(migration_id=migration_id, log_file=log_file, log_pos=log_pos, gtid_set=gtid_set))
        return
    cp.log_file, cp.log_pos, cp.gtid_set, cp.updated_at = log_file, log_pos, gtid_set, utcnow()


# ------------------------------------------------------------------------------ dead letters
def key_hash(table: str, source_pk: Sequence[Any]) -> str:
    raw = json.dumps([table, [jsonable(v) for v in source_pk]], separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def pending_key_hashes(session: Session, migration_id: str) -> set[str]:
    return set(
        session.scalars(
            select(CdcDeadLetter.key_hash).where(
                CdcDeadLetter.migration_id == migration_id, CdcDeadLetter.status == "pending"
            )
        )
    )


def pending_count(session: Session, migration_id: str) -> int:
    return int(
        session.scalar(
            select(func.count())
            .select_from(CdcDeadLetter)
            .where(CdcDeadLetter.migration_id == migration_id, CdcDeadLetter.status == "pending")
        )
        or 0
    )


def supersede(session: Session, migration_id: str, hashes: Iterable[str], note: str) -> int:
    """Close pending entries whose key has since been written, or has failed again, with a newer change."""
    wanted = sorted(set(hashes))
    closed = 0
    for i in range(0, len(wanted), 500):
        for dl in session.scalars(
            select(CdcDeadLetter).where(
                CdcDeadLetter.migration_id == migration_id,
                CdcDeadLetter.status == "pending",
                CdcDeadLetter.key_hash.in_(wanted[i : i + 500]),
            )
        ):
            resolve(dl, "superseded", actor="cdc_agent", note=note)
            closed += 1
    return closed


def supersede_tables(session: Session, migration_id: str, tables: Iterable[str], note: str) -> int:
    """Close pending entries for tables that are about to be copied again from scratch."""
    closed = 0
    for dl in session.scalars(
        select(CdcDeadLetter).where(
            CdcDeadLetter.migration_id == migration_id,
            CdcDeadLetter.status == "pending",
            CdcDeadLetter.table_name.in_(list(tables)),
        )
    ):
        resolve(dl, "superseded", actor="bulk_loader", note=note)
        closed += 1
    return closed


def resolve(dl: CdcDeadLetter, status: str, *, actor: str, note: str | None = None) -> None:
    dl.status = status
    dl.resolved_by = actor
    dl.resolution_note = note
    dl.resolved_at = utcnow()


def serialize_dead_letter(dl: CdcDeadLetter) -> dict[str, Any]:
    return {
        "id": dl.id,
        "table": dl.table_name,
        "op": dl.source_op,
        "pk": dl.source_pk,
        "status": dl.status,
        "error": dl.error,
        "log_file": dl.log_file,
        "log_pos": dl.log_pos,
        "attempts": dl.attempts,
        "resolved_by": dl.resolved_by,
        "resolution_note": dl.resolution_note,
        "created_at": dl.created_at.isoformat() if dl.created_at else None,
        "resolved_at": dl.resolved_at.isoformat() if dl.resolved_at else None,
    }
