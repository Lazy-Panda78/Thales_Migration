"""Entry points of managed CDC for the job runner, the API and the cutover agent."""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

from sqlalchemy.orm import Session

from app.agents.cdc_agent import build_table_specs
from app.agents.cdc_transactions import CdcStopRequested
from app.config import get_settings
from app.connectors.base import SourceAdapter, TargetAdapter
from app.connectors.factory import can_replicate, make_cdc_pipeline, make_source, make_target, uses_managed_cdc
from app.db import session_scope
from app.models import CdcStream, Migration
from app.services import cdc_ledger, cdc_stream
from app.services.events import latest_artifact, log_event, save_artifact

# Options of the polling reader for other engines. Ignoring them silently would surprise the caller.
_UNSUPPORTED = ("from_current", "log_file", "log_pos", "server_id", "tables", "max_events", "dry_run", "checkpoint_file")


def is_managed(session: Session, migration_id: str) -> bool:
    return session.get(CdcStream, migration_id) is not None


def migration_options(mig: Migration) -> dict[str, Any]:
    return {
        **dict(mig.options or {}),
        "source_database": mig.source_database,
        "target_instance": mig.target_instance,
        "target_database": mig.target_database,
    }


def _stream_tables(ddl_artifact: dict[str, Any]) -> list[str]:
    probe = get_settings().cdc_probe_table
    return [*build_table_specs(ddl_artifact), *([probe] if probe else [])]


def before_bulk_load(
    migration_id: str, options: dict[str, Any], ddl_artifact: dict[str, Any], *, full_reload: bool,
    should_stop: Callable[[], bool],
) -> bool:
    """Start the stream before the first row is copied, so no change falls between the copy and the stream.

    Returns False when changes of this source cannot be replicated with the current settings.
    """
    source = make_source(options)
    try:
        if uses_managed_cdc(source):
            cdc_stream.ensure_stream(
                migration_id, source, make_cdc_pipeline(options), _stream_tables(ddl_artifact),
                restart=full_reload, should_stop=should_stop,
            )
        return can_replicate(source)
    finally:
        source.close()


def run_consumer(
    migration_id: str, options: dict[str, Any], ddl_artifact: dict[str, Any] | None, source: SourceAdapter,
    target: TargetAdapter, *, params: dict[str, Any], job_id: str | None, should_stop: Callable[[], bool],
) -> dict[str, Any]:
    from app.agents.cdc_consumer import ManagedCdcConsumer

    if refused := [p for p in _UNSUPPORTED if params.get(p)]:
        raise ValueError(f"Managed CDC does not support: {', '.join(refused)}.")
    if ddl_artifact is None:
        raise ValueError("DDL artifact required before starting CDC.")
    pipeline = make_cdc_pipeline(options)
    try:
        cdc_stream.ensure_stream(
            migration_id, source, pipeline, _stream_tables(ddl_artifact), should_stop=should_stop
        )
    except CdcStopRequested:
        return {"status": "paused", "stopped_by_request": True, "connector": "datastream", "events_applied": 0}
    result = ManagedCdcConsumer(
        migration_id, source, target, pipeline, ddl_artifact, job_id=job_id, should_stop=should_stop
    ).run(until_idle=bool(params.get("until_idle")))
    with session_scope() as s:
        save_artifact(s, migration_id, "cdc_summary", result, status="final", job_id=job_id)
    return result


# ------------------------------------------------------------------------------ cutover
def prepare_cutover(
    migration_id: str, options: dict[str, Any], ddl_artifact: dict[str, Any] | None, *, params: dict[str, Any],
    job_id: str | None, should_stop: Callable[[], bool],
) -> dict[str, Any]:
    from app.services.cdc_barrier import DrainBarrier

    if ddl_artifact is None:
        raise ValueError("DDL artifact required before preparing the cutover.")
    source, target = make_source(options), make_target(options)
    try:
        return DrainBarrier(
            migration_id, source, target, make_cdc_pipeline(options), ddl_artifact, source_options=options,
            job_id=job_id, should_stop=should_stop,
        ).run(
            freeze_source=bool(params.get("freeze_source")),
            writes_stopped=bool(params.get("writes_stopped")),
            quick=bool(params.get("quick")),
        )
    finally:
        source.close()
        target.close()


def preparation_problem(session: Session, migration_id: str, source: SourceAdapter | None = None) -> str | None:
    """Why the cutover may not start, or None. With ``source``, also checks that it has not changed since."""
    from app.services.cdc_barrier import DRAIN_KIND, outstanding_work

    art = latest_artifact(session, migration_id, DRAIN_KIND)
    if art is None or not art.content.get("passed"):
        return "No successful cutover preparation. Run POST /cutover/prepare first."
    left = outstanding_work(session, migration_id)
    if left:
        return f"CDC work is left: {'; '.join(left)}. Prepare the cutover again."
    if source is not None:
        then, now = art.content["source_position"], source.binlog_position() or {}
        if (now.get("file"), now.get("position")) != (then["file"], then["position"]):
            return "The source changed after the cutover preparation. Stop writes and prepare again."
    return None


def resume_stream(session: Session, mig: Migration) -> str | None:
    """Let changes flow again after a rollback. Returns the error, if any, instead of failing the rollback."""
    row = session.get(CdcStream, mig.id)
    if row is None:
        return None
    try:
        control = make_cdc_pipeline(migration_options(mig)).control
        if control.status(row.stream_name).state in ("PAUSED", "DRAINING"):
            control.resume(row.stream_name)
        return None
    except Exception as exc:  # noqa: BLE001
        log_event(mig.id, "ERROR", "cdc_stream", f"Could not resume the change stream: {exc}", session=session)
        return f"{type(exc).__name__}: {exc}"


# ------------------------------------------------------------------------------ status
def describe(session: Session, migration_id: str) -> dict[str, Any]:
    from app.services.cdc_barrier import DRAIN_KIND

    row = session.get(CdcStream, migration_id)
    if row is None:
        return {"managed": False}
    files = cdc_ledger.file_summary(session, migration_id)
    drain = latest_artifact(session, migration_id, DRAIN_KIND)
    oldest = files.pop("oldest_waiting_at")
    return {
        "managed": True,
        "stream": {
            "name": row.stream_name,
            "state": row.state,
            "errors": row.errors or [],
            "start": {"file": row.start_file, "position": row.start_pos},
            "tables": row.tables,
            "freshness_seconds": row.freshness_seconds,
            "unsupported_events": row.unsupported_events,
            "checked_at": row.checked_at.isoformat() if row.checked_at else None,
        },
        "files": {**files, "oldest_waiting_at": oldest.isoformat() if oldest else None},
        "parked_keys": len(cdc_ledger.parked_hashes(session, migration_id)),
        "issues": [cdc_ledger.serialize_issue(i) for i in cdc_ledger.open_issues(session, migration_id)],
        "cutover_preparation": drain.content if drain else None,
    }
