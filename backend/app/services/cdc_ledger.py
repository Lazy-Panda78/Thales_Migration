"""Durable state of the managed CDC consumer: change files, parked keys, table boundaries and open issues.

Functions take an open session so callers decide what commits together.
"""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.orm import Session

from app.agents.cdc_events import SourceOrder, source_order
from app.connectors.object_store import ObjectInfo
from app.models import CdcDeadLetter, CdcFile, CdcIssue, CdcParkedKey, CdcTableBoundary, utcnow

_CHUNK = 500


def _chunks(items: Sequence[Any]) -> Iterable[Sequence[Any]]:
    for i in range(0, len(items), _CHUNK):
        yield items[i : i + _CHUNK]


# ------------------------------------------------------------------------------ files
def record_found(session: Session, migration_id: str, objects: Sequence[tuple[ObjectInfo, str | None]]) -> int:
    """Remember files that were not seen before. ``objects`` pairs each file with its table, when the path shows it."""
    added = 0
    for part in _chunks(objects):
        known = {
            (n, g)
            for n, g in session.execute(
                select(CdcFile.name, CdcFile.generation).where(
                    CdcFile.migration_id == migration_id, CdcFile.name.in_([o.name for o, _ in part])
                )
            )
        }
        for obj, table in part:
            if (obj.name, obj.generation) not in known:
                session.add(
                    CdcFile(
                        migration_id=migration_id, name=obj.name, generation=obj.generation, size=obj.size,
                        table_name=table, created_at=obj.created_at,
                    )
                )
                added += 1
        session.flush()
    return added


def _waiting(migration_id: str) -> Any:
    return (CdcFile.migration_id == migration_id, CdcFile.status == "found")


def next_files(session: Session, migration_id: str, *, limit: int, paused: set[str]) -> list[CdcFile]:
    """Oldest unapplied files, except those of paused tables."""
    stmt = select(CdcFile).where(*_waiting(migration_id))
    if paused:
        stmt = stmt.where(or_(CdcFile.table_name.is_(None), CdcFile.table_name.not_in(sorted(paused))))
    return list(session.scalars(stmt.order_by(CdcFile.created_at, CdcFile.id).limit(limit)))


def mark_applied(session: Session, file_events: dict[int, int]) -> None:
    now = utcnow()
    for file_id, events in file_events.items():
        session.execute(
            update(CdcFile).where(CdcFile.id == file_id).values(status="applied", events=events, applied_at=now)
        )


def forget_waiting_files(session: Session, migration_id: str) -> None:
    session.execute(delete(CdcFile).where(*_waiting(migration_id)))


def file_summary(session: Session, migration_id: str) -> dict[str, Any]:
    counts: dict[str, int] = {
        status: n
        for status, n in session.execute(
            select(CdcFile.status, func.count()).where(CdcFile.migration_id == migration_id).group_by(CdcFile.status)
        )
    }
    oldest = session.scalar(select(func.min(CdcFile.created_at)).where(*_waiting(migration_id)))
    waiting_bytes = session.scalar(select(func.sum(CdcFile.size)).where(*_waiting(migration_id)))
    return {
        "applied": int(counts.get("applied", 0)),
        "waiting": int(counts.get("found", 0)),
        "waiting_bytes": int(waiting_bytes or 0),
        "oldest_waiting_at": oldest,
    }


# ------------------------------------------------------------------------------ parked keys
def park(
    session: Session, migration_id: str, *, table: str, source_pk: list[Any], key_hash: str, source_op: str,
    log_file: str, log_pos: int, reason: str,
) -> None:
    """Remember that this key needs its current source row. Keeps the newest position when parked again."""
    row = session.scalar(
        select(CdcParkedKey).where(CdcParkedKey.migration_id == migration_id, CdcParkedKey.key_hash == key_hash)
    )
    if row is None:
        session.add(
            CdcParkedKey(
                migration_id=migration_id, table_name=table, source_pk=source_pk, key_hash=key_hash,
                source_op=source_op, log_file=log_file, log_pos=log_pos, reason=reason[:2000],
            )
        )
        session.flush()
        return
    if source_order(log_file, log_pos) > source_order(row.log_file, row.log_pos):
        row.log_file, row.log_pos, row.source_op = log_file, log_pos, source_op
        row.next_attempt_at = utcnow()
    row.reason = reason[:2000]


def due_parked(session: Session, migration_id: str, *, limit: int, everything: bool = False) -> list[CdcParkedKey]:
    stmt = select(CdcParkedKey).where(CdcParkedKey.migration_id == migration_id)
    if not everything:
        stmt = stmt.where(CdcParkedKey.next_attempt_at <= utcnow())
    return list(session.scalars(stmt.order_by(CdcParkedKey.next_attempt_at, CdcParkedKey.id).limit(limit)))


def postpone(row: CdcParkedKey, reason: str, *, base_delay: float) -> None:
    row.attempts += 1
    row.reason = reason[:2000]
    row.next_attempt_at = utcnow() + timedelta(seconds=min(60.0, base_delay * 2 ** min(row.attempts, 8)))


def parked_hashes(session: Session, migration_id: str) -> set[str]:
    return set(session.scalars(select(CdcParkedKey.key_hash).where(CdcParkedKey.migration_id == migration_id)))


def dead_letter_orders(session: Session, migration_id: str) -> dict[str, SourceOrder]:
    """Pending dead letters by key, with the position of the change each one is about."""
    rows = session.execute(
        select(CdcDeadLetter.key_hash, CdcDeadLetter.log_file, CdcDeadLetter.log_pos).where(
            CdcDeadLetter.migration_id == migration_id, CdcDeadLetter.status == "pending"
        )
    )
    return {k: source_order(f, p or 0) if f else SourceOrder(0, 0) for k, f, p in rows}


def unpark(session: Session, migration_id: str, done: dict[str, SourceOrder]) -> set[str]:
    """Forget parked keys that a change at the same or a later position has settled. Returns their hashes."""
    settled: set[str] = set()
    for part in _chunks(sorted(done)):
        for row in session.scalars(
            select(CdcParkedKey).where(CdcParkedKey.migration_id == migration_id, CdcParkedKey.key_hash.in_(part))
        ):
            if source_order(row.log_file, row.log_pos) <= done[row.key_hash]:
                settled.add(row.key_hash)
                session.delete(row)
    return settled


# ------------------------------------------------------------------------------ table reload boundaries
def set_table_boundaries(session: Session, migration_id: str, tables: Iterable[str], position: dict[str, Any]) -> None:
    """The tables are about to be copied again, so their older events no longer matter."""
    names = list(tables)
    session.execute(
        delete(CdcTableBoundary).where(
            CdcTableBoundary.migration_id == migration_id, CdcTableBoundary.table_name.in_(names)
        )
    )
    for t in names:
        session.add(
            CdcTableBoundary(
                migration_id=migration_id, table_name=t, log_file=str(position["file"]), log_pos=int(position["position"])
            )
        )
    session.execute(
        delete(CdcParkedKey).where(CdcParkedKey.migration_id == migration_id, CdcParkedKey.table_name.in_(names))
    )


def table_boundaries(session: Session, migration_id: str) -> dict[str, SourceOrder]:
    return {
        b.table_name: source_order(b.log_file, b.log_pos)
        for b in session.scalars(select(CdcTableBoundary).where(CdcTableBoundary.migration_id == migration_id))
    }


# ------------------------------------------------------------------------------ issues
def open_issues(session: Session, migration_id: str) -> list[CdcIssue]:
    return list(
        session.scalars(
            select(CdcIssue)
            .where(CdcIssue.migration_id == migration_id, CdcIssue.status == "open")
            .order_by(CdcIssue.id)
        )
    )


def paused_tables(session: Session, migration_id: str) -> set[str]:
    return {i.table_name for i in open_issues(session, migration_id) if i.pauses_table}


def raise_issue(
    session: Session, migration_id: str, *, table: str, kind: str, action: str, detail: str, pauses_table: bool
) -> bool:
    """Open an issue, or refresh the open one of the same kind. Returns True when it is new."""
    for issue in open_issues(session, migration_id):
        if issue.table_name == table and issue.kind == kind:
            issue.detail, issue.action = detail, action
            return False
    session.add(
        CdcIssue(
            migration_id=migration_id, table_name=table, kind=kind, action=action, detail=detail,
            pauses_table=pauses_table,
        )
    )
    session.flush()
    return True


def resolve_issue(issue: CdcIssue, *, actor: str, note: str) -> None:
    issue.status, issue.resolved_by, issue.resolution_note, issue.resolved_at = "resolved", actor, note, utcnow()


def resolve_table_issues(
    session: Session, migration_id: str, tables: Iterable[str], *, actor: str, note: str, kinds: set[str] | None = None
) -> list[str]:
    wanted, closed = set(tables), []
    for issue in open_issues(session, migration_id):
        if issue.table_name in wanted and (kinds is None or issue.kind in kinds):
            resolve_issue(issue, actor=actor, note=note)
            closed.append(f"{issue.table_name}: {issue.kind}")
    return closed


def serialize_issue(i: CdcIssue) -> dict[str, Any]:
    def iso(d: datetime | None) -> str | None:
        return d.isoformat() if d else None

    return {
        "id": i.id, "table": i.table_name, "kind": i.kind, "action": i.action, "detail": i.detail,
        "pauses_table": i.pauses_table, "status": i.status, "resolved_by": i.resolved_by,
        "resolution_note": i.resolution_note, "created_at": iso(i.created_at), "resolved_at": iso(i.resolved_at),
    }
