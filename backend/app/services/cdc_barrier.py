"""Proves that the target holds everything the source holds, before traffic moves.

With writes stopped: wait for Datastream to read the end of the binlog, pause the stream (it reports PAUSED only after
delivering what it has read), list every file, wait until all are applied, and compare the data. The comparison is the
actual proof, because it does not rely on Datastream's own metrics.
"""
from __future__ import annotations

import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.agents.cdc_transactions import CdcStopRequested
from app.agents.validator import ValidationAgent
from app.config import get_settings
from app.connectors.base import SourceAdapter, TargetAdapter
from app.connectors.factory import ManagedCdcPipeline
from app.db import session_scope
from app.models import CdcParkedKey, CdcStream, Job
from app.services import cdc_ledger, cdc_store
from app.services.events import log_event, save_artifact

DRAIN_KIND = "cdc_drain"
FULL_CHECKS = ["schema", "counts", "aggregates", "hashes", "samples", "fk_orphans"]
QUICK_CHECKS = ["counts", "aggregates", "fk_orphans"]


class DrainFailed(RuntimeError):
    pass


def outstanding_work(session: Session, migration_id: str) -> list[str]:
    """Everything that still separates the target from the captured changes, in words."""
    out: list[str] = []
    waiting = cdc_ledger.file_summary(session, migration_id)["waiting"]
    if waiting:
        out.append(f"{waiting} change file(s) not applied")
    parked = len(cdc_ledger.parked_hashes(session, migration_id))
    if parked:
        out.append(f"{parked} parked key(s)")
    dead = cdc_store.pending_count(session, migration_id)
    if dead:
        out.append(f"{dead} dead letter(s)")
    out += [f"open issue on {i.table_name}: {i.kind}" for i in cdc_ledger.open_issues(session, migration_id)]
    return out


class DrainBarrier:
    def __init__(
        self,
        migration_id: str,
        source: SourceAdapter,
        target: TargetAdapter,
        pipeline: ManagedCdcPipeline,
        ddl_artifact: dict[str, Any],
        *,
        source_options: dict[str, Any] | None = None,
        job_id: str | None = None,
        should_stop: Callable[[], bool] | None = None,
        poll_seconds: float = 2.0,
    ):
        self.mid, self.job_id = migration_id, job_id
        self.source, self.target, self.pipeline, self.ddl = source, target, pipeline, ddl_artifact
        self.should_stop = should_stop or (lambda: False)
        self.source_options = source_options or {}
        self.poll = poll_seconds
        self._quiet_since = time.monotonic()
        self.deadline = time.monotonic() + get_settings().cutover_drain_timeout_minutes * 60
        self.steps: list[dict[str, Any]] = []

    def run(self, *, freeze_source: bool, writes_stopped: bool, quick: bool) -> dict[str, Any]:
        with session_scope() as s:
            stream = s.get(CdcStream, self.mid)
        if stream is None:
            raise DrainFailed("This migration has no change stream.")
        frozen = paused = False
        try:
            if freeze_source and not self.source.is_read_only():
                self.source.set_read_only(True)
                frozen = True
            if not self.source.is_read_only() and not writes_stopped:
                raise DrainFailed(
                    "The source still accepts writes. Use freeze_source, or stop all writers and pass writes_stopped=true."
                )
            end = self._position()
            self._quiet_since = time.monotonic()
            self._step(f"Source stopped at {end['file']}:{end['position']}")
            self._wait("Datastream to read the last changes", lambda: self._captured(stream.stream_name))
            paused = True
            self.pipeline.control.pause(stream.stream_name)
            self._wait("the stream to deliver its last files", lambda: self._is_paused(stream.stream_name))
            self._list_all_files(stream)
            self._wait("all files to be applied", self._applied)
            if self._position() != end:
                raise DrainFailed("The source was written to during the drain. Stop all writers and prepare again.")
            report = ValidationAgent().run(
                self.mid, self.ddl, self.source, self.target, source_options=self.source_options,
                checks=QUICK_CHECKS if quick else FULL_CHECKS, job_id=self.job_id,
            )
            with session_scope() as s:
                save_artifact(s, self.mid, "validation_report", report, status="final", job_id=self.job_id)
            if not report["passed"]:
                raise DrainFailed(f"Final validation found {report['total_discrepancies']} difference(s).")
            self._step("Final validation passed" + (" without row hashes" if quick else ", including every row hash"))
        except BaseException as exc:
            self._undo(stream.stream_name, frozen=frozen, paused=paused)
            self._save(passed=False, quick=quick, frozen=False, error=f"{type(exc).__name__}: {exc}")
            raise
        return self._save(passed=True, quick=quick, frozen=frozen, position=end)

    # ------------------------------------------------------------------ steps
    def _position(self) -> dict[str, Any]:
        pos = self.source.binlog_position()
        if not pos or not pos.get("file"):
            raise DrainFailed("The source reports no binlog position.")
        return {"file": pos["file"], "position": pos["position"]}

    def _captured(self, stream_name: str) -> str | None:
        state = self.pipeline.control.status(stream_name).state
        if state in ("PAUSED", "DRAINING"):
            return None
        if state != "RUNNING":
            return f"stream is {state}"
        fresh = self.pipeline.control.freshness_seconds(stream_name)
        # Metrics arrive late, so a zero only counts once a full minute has passed since writes stopped.
        settle = 0.0 if self.pipeline.local else 60.0
        if fresh is None:
            return "stream metrics are not available"
        if fresh > 0:
            self._quiet_since = time.monotonic()
            return f"freshness is {fresh:.0f}s"
        return None if time.monotonic() - self._quiet_since >= settle else "waiting for current metrics"

    def _is_paused(self, stream_name: str) -> str | None:
        state = self.pipeline.control.status(stream_name).state
        return None if state == "PAUSED" else f"stream is {state}"

    def _list_all_files(self, stream: CdcStream) -> None:
        found = [(o, None) for o in self.pipeline.store.list(stream.prefix)]
        with session_scope() as s:
            added = cdc_ledger.record_found(s, self.mid, found)
        self._step(f"Complete listing: {len(found)} file(s), {added} new")

    def _applied(self) -> str | None:
        with session_scope() as s:
            consumer = s.scalar(
                select(Job.id).where(Job.migration_id == self.mid, Job.type == "cdc_sync", Job.status == "running")
            )
            for row in s.scalars(select(CdcParkedKey).where(CdcParkedKey.migration_id == self.mid)):
                row.next_attempt_at = datetime.now(timezone.utc)  # nothing else will arrive, so do not wait
            left = outstanding_work(s, self.mid)
        if left and consumer is None:
            raise DrainFailed(f"CDC is not running and work is left: {'; '.join(left)}")
        blocking = [x for x in left if x.startswith("open issue") or "dead letter" in x]
        if blocking:
            raise DrainFailed("; ".join(blocking))
        return "; ".join(left) or None

    # ------------------------------------------------------------------ helpers
    def _wait(self, what: str, check: Callable[[], str | None]) -> None:
        while (why := check()) is not None:
            if self.should_stop():
                raise CdcStopRequested("Cutover preparation was stopped")
            if time.monotonic() >= self.deadline:
                raise DrainFailed(f"Timed out waiting for {what}: {why}")
            time.sleep(self.poll)
        self._step(f"Finished waiting for {what}")

    def _step(self, text: str) -> None:
        self.steps.append({"at": datetime.now(timezone.utc).isoformat(), "step": text})
        log_event(self.mid, "INFO", "cdc_barrier", text, job_id=self.job_id)

    def _undo(self, stream_name: str, *, frozen: bool, paused: bool) -> None:
        """Return to normal replication. The source is unfrozen first, because that is what users notice."""
        for wanted, what, action in (
            (frozen, "unfreeze the source", lambda: self.source.set_read_only(False)),
            (paused, "resume the stream", lambda: self.pipeline.control.resume(stream_name)),
        ):
            if not wanted:
                continue
            try:
                action()
            except Exception as exc:  # noqa: BLE001
                log_event(self.mid, "ERROR", "cdc_barrier", f"Could not {what}: {exc}", job_id=self.job_id)

    def _save(
        self, *, passed: bool, quick: bool, frozen: bool, position: dict[str, Any] | None = None, error: str | None = None
    ) -> dict[str, Any]:
        out = {
            "passed": passed,
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "source_position": position,
            "source_frozen": frozen,
            "row_hashes_compared": passed and not quick,
            "steps": self.steps,
            "error": error,
        }
        with session_scope() as s:
            save_artifact(s, self.mid, DRAIN_KIND, out, status="final", job_id=self.job_id)
        return out
