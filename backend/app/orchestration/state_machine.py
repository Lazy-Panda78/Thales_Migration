"""Durable Migration Orchestrator & State Machine (Section 12 of technical specification)."""
from __future__ import annotations

from sqlalchemy.orm import Session

from app.models import Migration, StateTransition, utcnow
from app.services.events import log_event

ALL_STATES = {
    "CREATED",
    "SOURCE_CONNECTED",
    "SCHEMA_DISCOVERED",
    "COMPATIBILITY_ASSESSED",
    "DDL_REVIEWED",
    "TARGET_SCHEMA_READY",
    "BULK_MIGRATION_RUNNING",
    "BULK_MIGRATION_COMPLETE",
    "CDC_RUNNING",
    "VALIDATION_RUNNING",
    "CUTOVER_READY",
    "CUTOVER_IN_PROGRESS",
    "COMPLETED",
    "PAUSED",
    "FAILED",
    "NEEDS_ATTENTION",
}

ACTIVE_STATES = ALL_STATES - {"COMPLETED", "PAUSED", "FAILED", "NEEDS_ATTENTION"}
ERROR_OR_HOLD = {"PAUSED", "FAILED", "NEEDS_ATTENTION"}

# Explicit allowed forward / iterative transitions (Section 12 + safe re-runs / external bulk skip)
ALLOWED_TRANSITIONS: dict[str, set[str]] = {
    "CREATED": {"SOURCE_CONNECTED", "SCHEMA_DISCOVERED", "CDC_RUNNING"},
    "SOURCE_CONNECTED": {"SCHEMA_DISCOVERED", "CDC_RUNNING"},
    "SCHEMA_DISCOVERED": {"SCHEMA_DISCOVERED", "COMPATIBILITY_ASSESSED"},
    "COMPATIBILITY_ASSESSED": {"SCHEMA_DISCOVERED", "COMPATIBILITY_ASSESSED", "DDL_REVIEWED"},
    "DDL_REVIEWED": {"SCHEMA_DISCOVERED", "COMPATIBILITY_ASSESSED", "DDL_REVIEWED", "TARGET_SCHEMA_READY"},
    "TARGET_SCHEMA_READY": {
        "DDL_REVIEWED", "TARGET_SCHEMA_READY", "BULK_MIGRATION_RUNNING",
        "BULK_MIGRATION_COMPLETE", "CDC_RUNNING", "VALIDATION_RUNNING",  # allows validating or running CDC on already-loaded datasets
    },
    "BULK_MIGRATION_RUNNING": {"BULK_MIGRATION_COMPLETE"},
    "BULK_MIGRATION_COMPLETE": {"BULK_MIGRATION_RUNNING", "CDC_RUNNING", "VALIDATION_RUNNING", "CUTOVER_READY"},
    "CDC_RUNNING": {"SCHEMA_DISCOVERED", "BULK_MIGRATION_COMPLETE", "VALIDATION_RUNNING", "CUTOVER_READY", "BULK_MIGRATION_RUNNING"},
    "VALIDATION_RUNNING": {"BULK_MIGRATION_COMPLETE", "CDC_RUNNING", "CUTOVER_READY"},
    "CUTOVER_READY": {"VALIDATION_RUNNING", "CDC_RUNNING", "CUTOVER_IN_PROGRESS", "BULK_MIGRATION_RUNNING"},
    "CUTOVER_IN_PROGRESS": {"COMPLETED"},
    "COMPLETED": set(),
    "PAUSED": ACTIVE_STATES,
    "FAILED": ACTIVE_STATES,
    "NEEDS_ATTENTION": ACTIVE_STATES,
}


class InvalidStateTransition(ValueError):
    pass


def can_transition(from_state: str, to_state: str) -> bool:
    if to_state not in ALL_STATES:
        return False
    if from_state == to_state:
        return True
    if to_state in ERROR_OR_HOLD and from_state != "COMPLETED":
        return True
    return to_state in ALLOWED_TRANSITIONS.get(from_state, set())


def transition(
    session: Session,
    migration: Migration,
    to_state: str,
    *,
    actor: str = "orchestrator",
    reason: str | None = None,
    force: bool = False,
) -> StateTransition:
    from_state = migration.state
    if not force and not can_transition(from_state, to_state):
        raise InvalidStateTransition(f"Transition {from_state} -> {to_state} is not allowed")

    if to_state in ERROR_OR_HOLD and from_state not in ERROR_OR_HOLD:
        migration.paused_from_state = from_state
    elif from_state in ERROR_OR_HOLD and to_state not in ERROR_OR_HOLD:
        migration.paused_from_state = None

    migration.state = to_state
    migration.updated_at = utcnow()

    rec = StateTransition(
        migration_id=migration.id,
        from_state=from_state,
        to_state=to_state,
        actor=actor,
        reason=reason,
    )
    session.add(rec)
    log_event(
        migration.id,
        "WARNING" if to_state in ERROR_OR_HOLD else "INFO",
        "state_machine",
        f"State transition: {from_state} -> {to_state}" + (f" ({reason})" if reason else ""),
        session=session,
    )
    return rec
