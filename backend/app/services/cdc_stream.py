"""Keeps one managed change stream per migration and makes sure it covers every change since the bulk load began."""
from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from typing import Any

from sqlalchemy.orm import Session

from app.agents.cdc_events import SourceOrder, source_order, split_log_file
from app.agents.cdc_transactions import CdcConsistencyError, CdcStopRequested
from app.config import get_settings
from app.connectors.base import SourceAdapter
from app.connectors.factory import ManagedCdcPipeline
from app.db import session_scope
from app.models import CdcStream, utcnow
from app.services import cdc_ledger, cdc_store
from app.services.events import log_event

_CREATING = "CREATING"


def source_server_uuid(source: SourceAdapter) -> str | None:
    rows = source.query("SELECT @@server_uuid AS server_uuid")
    return str(rows[0]["server_uuid"]) if rows else None


def check_same_server(source: SourceAdapter, stream: CdcStream) -> None:
    """Binlog positions only have an order on one server, so a failover needs a new boundary and a new load."""
    now = source_server_uuid(source)
    if stream.server_uuid and now and now != stream.server_uuid:
        raise CdcConsistencyError(
            "The source is now a different MySQL server than the one the stream started from (server_uuid changed). "
            "Binlog positions of two servers cannot be compared. Reload with reset_checkpoints=true."
        )


def ensure_stream(
    migration_id: str,
    source: SourceAdapter,
    pipeline: ManagedCdcPipeline,
    tables: Sequence[str],
    *,
    restart: bool = False,
    should_stop: Callable[[], bool] | None = None,
    poll_seconds: float = 5.0,
) -> CdcStream:
    """Create, start or resume the stream and wait until it is running.

    ``restart`` is set when every table is about to be copied again. Only then may a stream begin at a new position,
    because rows copied earlier depend on every change after the first position.
    """
    with session_scope() as s:
        row = s.get(CdcStream, migration_id)
        boundary = cdc_store.load_bulk_boundary(s, migration_id)
    missing = sorted(set(tables) - set(row.tables or [])) if row else []
    state = pipeline.control.status(row.stream_name).state if row and row.state != _CREATING else None

    if row is not None and (missing or state in ("MISSING", "FAILED_PERMANENTLY")):
        # Applying events again is harmless, so a replacement stream repeats everything from the first position. Only a
        # full reload may move that position.
        why = f"does not include table(s) {', '.join(missing)}" if missing else f"is {state}"
        log_event(migration_id, "WARNING", "cdc_stream", f"Replacing change stream {row.stream_name}: it {why}")
        if state in ("RUNNING", "STARTING"):
            pipeline.control.pause(row.stream_name)
        start = None if restart else {"file": row.start_file, "position": row.start_pos}
        row = _register(migration_id, source, pipeline, tables, start, previous=row)
    elif row is None:
        start = None if restart or not boundary.recorded else boundary.binlog
        if boundary.recorded and not restart and not start:
            raise CdcConsistencyError(
                "The source position before the bulk load is unknown. Reload with reset_checkpoints=true."
            )
        row = _register(migration_id, source, pipeline, tables, start, previous=None)
    elif restart and not _continues(source, row):
        log_event(migration_id, "WARNING", "cdc_stream", f"Replacing change stream {row.stream_name}: the source's binlog started over")
        if state in ("RUNNING", "STARTING"):
            pipeline.control.pause(row.stream_name)
        row = _register(migration_id, source, pipeline, tables, None, previous=row)
    else:
        check_same_server(source, row)

    if row.state == _CREATING:
        _create(row, source, pipeline)
        pipeline.control.run_from(row.stream_name, row.start_file, row.start_pos)
    elif state == "NOT_STARTED":
        pipeline.control.run_from(row.stream_name, row.start_file, row.start_pos)
    elif state in ("PAUSED", "DRAINING"):
        pipeline.control.resume(row.stream_name)
    return _wait_running(row, pipeline, should_stop or (lambda: False), poll_seconds)


def _continues(source: SourceAdapter, row: CdcStream) -> bool:
    """False after a failover to another server or a binlog reset, when old positions mean nothing."""
    pos = source.binlog_position()
    if not pos or source_server_uuid(source) != row.server_uuid:
        return False
    return source_order(str(pos["file"]), int(pos["position"])) >= source_order(row.start_file, row.start_pos)


def _register(
    migration_id: str, source: SourceAdapter, pipeline: ManagedCdcPipeline, tables: Sequence[str],
    start: dict[str, Any] | None, *, previous: CdcStream | None,
) -> CdcStream:
    """Store the start position before anything is created, so a crash cannot make a later attempt start later."""
    cfg = get_settings()
    fresh = start is None
    if start is None:
        start = source.binlog_position()
    elif not _binlog_available(source, str(start["file"])):
        raise CdcConsistencyError(
            f"Binlog {start['file']}, from which changes are needed, was already removed from the source. "
            "Reload with reset_checkpoints=true."
        )
    if not start or not start.get("file"):
        raise CdcConsistencyError("The source reports no binlog position. Ensure log_bin=ON.")
    split_log_file(str(start["file"]))
    stream_id = f"cdc-{migration_id}"
    if previous is not None:
        tail = previous.stream_name.rsplit("/", 1)[-1].removeprefix(stream_id).lstrip("-")
        stream_id += f"-{int(tail or 1) + 1}"
    row = CdcStream(
        migration_id=migration_id,
        stream_name=stream_id,
        prefix="" if pipeline.local else f"{cfg.cdc_bucket_prefix.strip('/')}/{stream_id}/".lstrip("/"),
        start_file=str(start["file"]),
        start_pos=int(start["position"]),
        server_uuid=source_server_uuid(source),
        tables=sorted(tables),
        state=_CREATING,
        created_at=utcnow(),
    )
    with session_scope() as s:
        if fresh and previous is not None:  # every table is copied again, so changes of the old stream are obsolete
            cdc_ledger.forget_waiting_files(s, migration_id)
        return s.merge(row)


def _binlog_available(source: SourceAdapter, log_file: str) -> bool:
    rows = source.query("SHOW BINARY LOGS")
    return not rows or any(str(r.get("Log_name")) == log_file for r in rows)


def _create(row: CdcStream, source: SourceAdapter, pipeline: ManagedCdcPipeline) -> None:
    from google.api_core.exceptions import AlreadyExists

    stream_id = row.stream_name.rsplit("/", 1)[-1]
    try:
        row.stream_name = pipeline.control.create(
            stream_id, database=source.database, tables=row.tables, path=f"/{row.prefix}"
        )
    except AlreadyExists:  # created by an attempt that crashed before it could be recorded
        row.stream_name = pipeline.control.full_name(stream_id)
    row.state = "NOT_STARTED"
    with session_scope() as s:
        s.merge(row)
    log_event(
        row.migration_id, "INFO", "cdc_stream",
        f"Change stream {stream_id} created; it starts at {row.start_file}:{row.start_pos}",
    )


def _wait_running(
    row: CdcStream, pipeline: ManagedCdcPipeline, should_stop: Callable[[], bool], poll_seconds: float
) -> CdcStream:
    deadline = time.monotonic() + get_settings().cdc_stream_start_timeout_seconds
    while True:
        status = pipeline.control.status(row.stream_name)
        if status.state == "RUNNING":
            with session_scope() as s:
                stored = s.get(CdcStream, row.migration_id)
                assert stored is not None
                stored.state, stored.errors, stored.checked_at = status.state, status.errors, utcnow()
                return stored
        if status.state in ("FAILED_PERMANENTLY", "MISSING") or time.monotonic() >= deadline:
            raise RuntimeError(f"Change stream {row.stream_name} did not start: {status.state} {status.errors}")
        if should_stop():
            raise CdcStopRequested()
        time.sleep(poll_seconds)


def refresh(session: Session, migration_id: str, pipeline: ManagedCdcPipeline) -> CdcStream | None:
    """Store the stream's state, errors and metrics. Discarded events become an issue that blocks cutover."""
    row = session.get(CdcStream, migration_id)
    if row is None or row.state == _CREATING:
        return row
    status = pipeline.control.status(row.stream_name)
    row.state, row.errors, row.checked_at = status.state, status.errors, utcnow()
    try:
        row.freshness_seconds = pipeline.control.freshness_seconds(row.stream_name)
        discarded = pipeline.control.unsupported_events(row.stream_name, row.created_at)
    except Exception as exc:  # noqa: BLE001  (metrics are advisory; replication goes on without them)
        row.freshness_seconds = None
        log_event(migration_id, "WARNING", "cdc_stream", f"Stream metrics unavailable: {type(exc).__name__}: {exc}", session=session)
        return row
    if discarded > row.unsupported_events:
        cdc_ledger.raise_issue(
            session, migration_id, table="*", kind="unsupported_events", action="investigate", pauses_table=False,
            detail=f"Datastream discarded {discarded} event(s) it could not process. See the stream's logs for the "
            "tables, then reload them.",
        )
        row.unsupported_events = discarded
    return row


def boundary_order(session: Session, migration_id: str) -> tuple[SourceOrder, Any]:
    """Position before the first bulk-copied row, and when it was recorded. Older events are already in the copy."""
    boundary = cdc_store.load_bulk_boundary(session, migration_id)
    stream = session.get(CdcStream, migration_id)
    assert stream is not None
    start = source_order(stream.start_file, stream.start_pos)
    if boundary.binlog and boundary.binlog.get("file"):
        loaded = source_order(str(boundary.binlog["file"]), int(boundary.binlog["position"]))
        if loaded < start:
            raise CdcConsistencyError(
                f"The stream starts at {stream.start_file}:{stream.start_pos}, after the bulk load began at "
                f"{boundary.binlog['file']}:{boundary.binlog['position']}. Changes in between are missing; reload."
            )
        return loaded, boundary.recorded_at or stream.created_at
    return start, stream.created_at
