"""Applies the change files of a managed stream to the target.

The loop is: find files, read the oldest ones, keep the newest event of each key, write what is newer than the target,
then mark the files as applied. A crash at any point only means that some files are read again (see
``cdc_versioned_apply``).

Some changes cannot be written from the event alone: a child whose parent has not arrived, two values that swap places
under a unique index, or two changes at one binlog position. Those keys are *parked*. A parked key is settled by copying
its current row from the source, so no row values are stored outside the source, the bucket and the target.
"""
from __future__ import annotations

import time
import uuid
from collections import deque
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from app.agents.cdc_agent import TableCdcSpec, build_table_specs, plan_row
from app.agents.cdc_events import ChangeEvent, ChangeFile, SourceOrder, row_digest, select_form, source_order, split_log_file
from app.agents.cdc_transactions import CdcConsistencyError, CdcStopRequested, CdcTargetUnavailable, outage_delay
from app.agents.cdc_versioned_apply import FROM_SOURCE, VersionedApplier, VersionedUnit
from app.agents.schema_drift import find_drift, ignored_columns
from app.agents.values import from_jsonable, jsonable
from app.config import get_settings
from app.connectors.base import SourceAdapter, TargetAdapter
from app.connectors.errors import is_transient
from app.connectors.factory import ManagedCdcPipeline
from app.db import session_scope
from app.models import CdcDeadLetter, CdcFile, CdcParkedKey, CdcStream, utcnow
from app.services import cdc_ledger, cdc_store, cdc_stream
from app.services.cdc_monitor import record_heartbeat
from app.services.events import log_event

CONNECTOR = "datastream"
_COUNTER = {"INSERT": "ins", "UPDATE": "upd", "DELETE": "del"}
_CLOCK_TOLERANCE = timedelta(minutes=5)


@dataclass
class ParkedKey:
    """Detached copy of a parked key, or a new one that is not stored yet."""

    table: str
    source_pk: list[Any]
    key_hash: str
    source_op: str
    log_file: str
    log_pos: int
    reason: str
    first_seen_at: datetime | None = None

    @classmethod
    def of(cls, u: VersionedUnit, reason: str) -> ParkedKey:
        return cls(u.table, u.source_pk, u.key_hash, u.source_op, u.log_file, u.order.pos, reason)


def is_order_dependent(exc: BaseException) -> bool:
    """True for constraint errors that another change, still on its way, may resolve."""
    from google.api_core import exceptions as gexc

    if isinstance(exc, (gexc.FailedPrecondition, gexc.AlreadyExists)):
        return True
    return isinstance(exc, gexc.NotFound) and "parent row" in str(exc).lower()


class RowRepairer:
    """Copies current source rows to the target at a given position. Used for parked keys and dead letters."""

    def __init__(self, source: SourceAdapter, specs: dict[str, TableCdcSpec], applier: VersionedApplier):
        self._source, self._specs, self._applier = source, specs, applier

    def repair(self, keys: Sequence[ParkedKey]) -> tuple[dict[str, SourceOrder], dict[str, BaseException]]:
        """Returns the settled keys with their positions, and the errors of the others."""
        units: list[VersionedUnit] = []
        by_table: dict[str, list[ParkedKey]] = {}
        errors: dict[str, BaseException] = {}
        for k in keys:
            by_table.setdefault(k.table, []).append(k)
        for table, group in by_table.items():
            spec = self._specs.get(table)
            if spec is None or any(len(k.source_pk) != len(spec.pk) for k in group):
                errors.update({k.key_hash: ValueError("Key does not match the approved schema") for k in group})
                continue
            for i in range(0, len(group), 200):
                units.extend(self._read(spec, group[i : i + 200]))
        outcome = self._applier.apply_units(units)
        errors.update({u.key_hash: u.error for u in outcome.failed if u.error is not None})  # type: ignore[attr-defined]
        return {u.key_hash: u.order for u in outcome.applied}, errors  # type: ignore[attr-defined]

    def _read(self, spec: TableCdcSpec, group: list[ParkedKey]) -> Iterable[VersionedUnit]:
        rows = self._source.fetch_by_keys(
            spec.table, list(spec.columns), list(spec.pk), [[from_jsonable(v) for v in k.source_pk] for k in group]
        )
        found: dict[str, dict[str, Any]] = {}
        for r in rows:
            values = dict(zip(spec.columns, r))
            found[cdc_store.key_hash(spec.table, [values[p] for p in spec.pk])] = values
        for k in group:
            row = found.get(k.key_hash)
            values = row if row is not None else dict(zip(spec.pk, [from_jsonable(v) for v in k.source_pk]))
            planned = plan_row("INSERT" if row is not None else "DELETE", spec, {"values": values})[0]
            yield VersionedUnit(
                source_op=k.source_op, table=spec.table, source_pk=k.source_pk, mutation=planned.mutation,
                error=planned.error, key_hash=k.key_hash, order=source_order(k.log_file, k.log_pos),
                log_file=k.log_file, digest=FROM_SOURCE,
            )


def make_applier(
    target: TargetAdapter, scope: str, specs: dict[str, TableCdcSpec], *,
    outage_max_seconds: float | None = None, **callbacks: Any,
) -> VersionedApplier:
    cfg = get_settings()
    index_counts: dict[str, int] = {}
    for tbl in target.list_indexes().values():
        index_counts[tbl.lower()] = index_counts.get(tbl.lower(), 0) + 1
    return VersionedApplier(
        target,
        scope,
        table_rank={t: i for i, t in enumerate(specs)},  # parents come first in the approved load order
        index_counts=index_counts,
        max_commit_rows=cfg.cdc_max_commit_rows,
        max_mutations=cfg.spanner_max_mutations,
        max_bytes=cfg.spanner_max_commit_bytes,
        max_retries=cfg.cdc_max_retries,
        base_delay=cfg.cdc_retry_base_delay,
        outage_max_seconds=cfg.cdc_outage_max_seconds if outage_max_seconds is None else outage_max_seconds,
        **callbacks,
    )


class ManagedCdcConsumer:
    def __init__(
        self,
        migration_id: str,
        source: SourceAdapter,
        target: TargetAdapter,
        pipeline: ManagedCdcPipeline,
        ddl_artifact: dict[str, Any],
        *,
        job_id: str | None = None,
        should_stop: Callable[[], bool] | None = None,
    ):
        self.cfg = get_settings()
        self.mid, self.job_id = migration_id, job_id
        self.source, self.target, self.pipeline, self.ddl = source, target, pipeline, ddl_artifact
        self.should_stop = should_stop or (lambda: False)
        self.specs = build_table_specs(ddl_artifact)
        if not self.specs:
            raise ValueError("No tables selected for CDC replication.")
        mappings = ddl_artifact["table_mappings"]
        keyless = sorted(t for t in self.specs if mappings[t].get("synthetic_pk"))
        if keyless:
            raise CdcConsistencyError(f"Tables without a primary key cannot be replicated: {', '.join(keyless)}")
        self.to_select = {t: select_form(mappings[t]["columns"]) for t in self.specs}
        self.ignored = ignored_columns(ddl_artifact)
        self.generated = {
            (t, c["name"]) for t in self.specs for c in mappings[t]["columns"] if c.get("is_generated")
        }
        with session_scope() as s:
            scope = cdc_store.version_scope(s, migration_id)
        self.applier = make_applier(
            target, scope, self.specs,
            should_stop=self.should_stop, on_retry=self._on_retry, on_outage=self._on_outage,
        )
        self.repairer = RowRepairer(source, self.specs, self.applier)

        self.tables = {t: {"ins": 0, "upd": 0, "del": 0} for t in self.specs}
        self.stats = {"read": 0, "applied": 0, "stale": 0, "commits": 0, "retries": 0, "errors": 0, "repaired": 0}
        self.backlog_since: datetime | None = None
        self.last_event_at: datetime | None = None
        self.newest: tuple[str, int] | None = None
        self._recent: deque[tuple[float, int]] = deque()
        self._started = time.monotonic()
        self._next: dict[str, float] = {}
        self._probes: dict[str, float] = {}  # token -> when it was written
        self._probe_latency: float | None = None
        self._probe_seen_at: float | None = None
        self._count_diffs: dict[str, int] = {}

    # ------------------------------------------------------------------ main loop
    def run(self, *, until_idle: bool = False) -> dict[str, Any]:
        """Consume until stopped. ``until_idle`` returns once every file is applied and no parked key is due."""
        self._check_target_columns()
        self.target.ensure_version_table()
        self._close_solved_issues()
        with session_scope() as s:
            stream = s.get(CdcStream, self.mid)
            if stream is None:
                raise CdcConsistencyError("This migration has no change stream. Start CDC again to create one.")
            self.boundary, self.boundary_time = cdc_stream.boundary_order(s, self.mid)
            self.table_boundaries = cdc_ledger.table_boundaries(s, self.mid)
            self.parked = cdc_ledger.parked_hashes(s, self.mid)
            self.dead = cdc_ledger.dead_letter_orders(s, self.mid)
        self.stream = stream
        self.log_name = split_log_file(stream.start_file)[0]
        self.prefix, self.database = stream.prefix, self.source.database
        cdc_stream.check_same_server(self.source, stream)
        self._log("INFO", f"Managed CDC started from {stream.start_file}:{stream.start_pos} on {len(self.specs)} table(s)")
        self._heartbeat("running", force=True)

        stopped, failures, failing_since = False, 0, 0.0
        try:
            while True:
                if self.should_stop():
                    stopped = True
                    break
                try:
                    busy = self._step()
                    failures = 0
                except CdcStopRequested:
                    stopped = True
                    break
                except CdcTargetUnavailable:
                    raise
                except Exception as exc:  # noqa: BLE001
                    if not is_transient(exc):
                        raise
                    # The bucket, the source or the state database is unavailable. Nothing was marked as applied.
                    failing_since = failing_since if failures else time.monotonic()
                    failures += 1
                    if time.monotonic() - failing_since >= self.cfg.cdc_outage_max_seconds:
                        raise
                    self._on_outage(exc, time.monotonic() - failing_since)
                    self._sleep(outage_delay(failures, self.cfg.cdc_retry_base_delay))
                    continue
                if not busy:
                    if until_idle:
                        break
                    self._sleep(min(1.0, self.cfg.cdc_list_interval_seconds))
        except Exception:
            self._heartbeat("error", force=True)
            raise
        status = "paused" if stopped else "caught_up"
        self._heartbeat(status, force=True)
        return self._summary(status, stopped)

    def _step(self) -> bool:
        """One round of work. Returns False when there was nothing to do."""
        if self._due("stream", self.cfg.cdc_stream_check_interval_seconds):
            self._check_stream()
        if self._due("schema", self.cfg.cdc_schema_check_interval_seconds):
            self._check_schema()
        self._write_probe()
        if self._due("full_list", self.cfg.cdc_full_list_interval_seconds):
            self.discover(full=True)
            self._due("list", self.cfg.cdc_list_interval_seconds)
        elif self._due("list", self.cfg.cdc_list_interval_seconds):
            self.discover(full=False)
        files = self._apply_files()
        repaired = self._retry_parked()
        if not files:
            self._compare_row_counts()
        self._heartbeat("running")
        return bool(files or repaired)

    def _due(self, name: str, interval: float) -> bool:
        now = time.monotonic()
        if now < self._next.get(name, 0.0):
            return False
        self._next[name] = now + interval
        return True

    def _sleep(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while not self.should_stop() and (left := end - time.monotonic()) > 0:
            time.sleep(min(0.5, left))

    # ------------------------------------------------------------------ finding files
    def discover(self, *, full: bool) -> int:
        store, folders = self.pipeline.store, {f"{self.prefix}{self.database}_{t}/": t for t in self.specs}
        if full:
            found = list(store.list(self.prefix))
        else:
            # Datastream puts files into <schema>_<table>/yyyy/mm/dd/hh/mm/. Files that turn up in older folders are
            # found by the full listing.
            since = datetime.now(timezone.utc) - timedelta(seconds=self.cfg.cdc_list_lookback_seconds)
            found = [o for f in folders for o in store.list(f, start_offset=f + since.strftime("%Y/%m/%d/%H/%M"))]

        def table_of(name: str) -> str | None:
            return next((t for f, t in folders.items() if name.startswith(f)), None)

        with session_scope() as s:
            return cdc_ledger.record_found(s, self.mid, [(o, table_of(o.name)) for o in found])

    # ------------------------------------------------------------------ applying files
    def _apply_files(self) -> int:
        with session_scope() as s:
            files = cdc_ledger.next_files(
                s, self.mid, limit=self.cfg.cdc_max_batch_files, paused=cdc_ledger.paused_tables(s, self.mid)
            )
        if not files:
            self.backlog_since = None
            return 0
        self.backlog_since = files[0].created_at
        batch: dict[str, VersionedUnit | ParkedKey] = {}
        done: dict[int, int] = {}
        for f in files:
            events = self._read_file(f, batch)
            if events is not None:
                done[f.id] = events
        self._flush(batch)
        with session_scope() as s:
            cdc_ledger.mark_applied(s, done)
        return len(done)

    def _read_file(self, f: CdcFile, batch: dict[str, VersionedUnit | ParkedKey]) -> int | None:
        """Add the file's events to the batch, writing whenever the batch is full. None: the table is now paused."""
        events = 0
        with self.pipeline.store.open(f.name, f.generation) as stream:
            change_file = ChangeFile(stream)
            shape: str | None = None
            for ev in change_file:
                events += 1
                self.stats["read"] += 1
                if ev.database != self.database or (ev.table not in self.specs and not self._is_probe(ev)):
                    continue
                if self._is_probe(ev):
                    self._see_probe(ev)
                    continue
                if shape is None:
                    shape = self._check_shape(ev.table, change_file.columns)
                if shape == "paused":
                    with session_scope() as s:
                        s.merge(f).table_name = ev.table
                    return None
                self._add(ev, batch, from_source=shape == "from_source")
                if len(batch) >= self.cfg.cdc_max_buffered_rows:
                    self._flush(batch)
        if change_file.skipped_backfill:
            self._log("INFO", f"Ignored {change_file.skipped_backfill} backfill row(s) in {f.name}")
        return events

    def _add(self, ev: ChangeEvent, batch: dict[str, VersionedUnit | ParkedKey], *, from_source: bool) -> None:
        order = ev.order
        if split_log_file(ev.log_file)[0] != self.log_name:
            raise CdcConsistencyError(
                f"Binlog files are now named '{ev.log_file}' instead of '{self.log_name}.*'; the source server changed."
            )
        if order < self.boundary:
            if ev.source_time > _utc(self.boundary_time) + _CLOCK_TOLERANCE:
                raise CdcConsistencyError(
                    f"A change made at {ev.source_time.isoformat()} has position {ev.log_file}:{ev.log_pos}, before the "
                    "start of this migration. The source's binlog numbering was reset; reload every table."
                )
            return
        if order < self.table_boundaries.get(ev.table, SourceOrder(0, 0)):
            return
        self._note(ev)
        spec, convert = self.specs[ev.table], self.to_select[ev.table]
        values = {c: convert[c](v) for c, v in ev.payload.items() if c in convert}
        pk = [jsonable(values.get(p)) for p in spec.pk]
        key = cdc_store.key_hash(ev.table, pk)
        previous = batch.get(key)
        if previous is not None and _order_of(previous) > order:
            self.stats["stale"] += 1
            return
        if from_source:
            batch[key] = ParkedKey(ev.table, pk, key, ev.source_op, ev.log_file, ev.log_pos, "Written before a schema change")
            return
        digest = row_digest(ev.is_delete, values)
        if previous is not None and _order_of(previous) == order:
            if isinstance(previous, VersionedUnit) and previous.digest != digest:
                batch[key] = ParkedKey.of(previous, "Several changes at one binlog position")
            return
        planned = plan_row("DELETE" if ev.is_delete else "INSERT", spec, {"values": values})[0]
        batch[key] = VersionedUnit(
            source_op=ev.source_op, table=ev.table, source_pk=pk, mutation=planned.mutation, error=planned.error,
            key_hash=key, order=order, log_file=ev.log_file, digest=digest,
        )

    def _note(self, ev: ChangeEvent) -> None:
        if self.last_event_at is None or ev.source_time > self.last_event_at:
            self.last_event_at = ev.source_time
        if self.newest is None or ev.order > source_order(*self.newest):
            self.newest = (ev.log_file, ev.log_pos)

    def _flush(self, batch: dict[str, VersionedUnit | ParkedKey]) -> None:
        """Write the batch, then store what could not be written. Only after this may its files be marked applied."""
        if not batch:
            return
        units = [u for u in batch.values() if isinstance(u, VersionedUnit)]
        repair = [k for k in batch.values() if isinstance(k, ParkedKey)]
        outcome = self.applier.apply_units(units)
        self.stats["commits"] += outcome.commits
        written = 0
        for u in outcome.applied:
            assert isinstance(u, VersionedUnit)
            if u.decision == "apply":
                self.tables[u.table][_COUNTER[u.source_op]] += 1
                written += 1
            else:
                self.stats["stale"] += 1
        self.stats["applied"] += written
        self._recent.append((time.monotonic(), written))
        repair += [ParkedKey.of(u, "Several changes at one binlog position") for u in outcome.conflicts]
        rejected: list[tuple[ParkedKey, BaseException]] = []
        for u in outcome.failed:
            assert isinstance(u, VersionedUnit) and u.error is not None
            k = ParkedKey.of(u, _describe(u.error))
            if is_order_dependent(u.error):
                repair.append(k)
            else:
                rejected.append((k, u.error))
        self._store({u.key_hash: u.order for u in outcome.applied}, repair, rejected)  # type: ignore[attr-defined]
        batch.clear()
        self._heartbeat("running")

    def _store(
        self, settled: dict[str, SourceOrder], park: Sequence[ParkedKey], rejected: Sequence[tuple[ParkedKey, BaseException]]
    ) -> None:
        with session_scope() as s:
            touched = {k: o for k, o in settled.items() if k in self.parked}
            if touched:
                self.parked -= cdc_ledger.unpark(s, self.mid, touched)
            repaired = {k for k, o in settled.items() if k in self.dead and self.dead[k] <= o}
            if repaired:
                cdc_store.supersede(s, self.mid, repaired, "A later change to this key was applied")
            # An older change must not replace the dead letter of a newer one.
            rejected = [(k, e) for k, e in rejected if k.key_hash not in self.dead or self.dead[k.key_hash] < _order_of(k)]
            for k in park:
                cdc_ledger.park(
                    s, self.mid, table=k.table, source_pk=k.source_pk, key_hash=k.key_hash, source_op=k.source_op,
                    log_file=k.log_file, log_pos=k.log_pos, reason=k.reason,
                )
            for k, exc in rejected:
                cdc_store.supersede(s, self.mid, [k.key_hash], "A later change to this key was rejected")
                s.add(
                    CdcDeadLetter(
                        migration_id=self.mid, table_name=k.table, source_op=k.source_op, source_pk=k.source_pk,
                        key_hash=k.key_hash, error=_describe(exc)[:2000], log_file=k.log_file, log_pos=k.log_pos,
                    )
                )
        for key in repaired:
            del self.dead[key]
        self.parked |= {k.key_hash for k in park}
        for k, exc in rejected:
            self.dead[k.key_hash] = _order_of(k)
            self.stats["errors"] += 1
            self._log("ERROR", f"CDC dead letter [{k.source_op} {k.table} @ {k.log_file}:{k.log_pos}]: {exc}", {"pk": k.source_pk})
        if len(self.dead) >= self.cfg.cdc_max_dlq_events:
            raise RuntimeError(f"CDC exceeded max DLQ threshold ({self.cfg.cdc_max_dlq_events} unresolved rows).")

    # ------------------------------------------------------------------ parked keys
    def _retry_parked(self) -> int:
        """Settle parked keys from the source. They go into shared commits first, so swapped values can succeed."""
        if not self.parked:
            return 0
        with session_scope() as s:
            paused = cdc_ledger.paused_tables(s, self.mid)
            keys = [
                ParkedKey(
                    r.table_name, list(r.source_pk), r.key_hash, r.source_op, r.log_file, r.log_pos, r.reason,
                    r.first_seen_at,
                )
                for r in cdc_ledger.due_parked(s, self.mid, limit=1000)
                if r.table_name not in paused
            ]
        if not keys:
            return 0
        settled, errors = self.repairer.repair(keys)
        self.stats["repaired"] += len(settled)
        expired: list[tuple[ParkedKey, BaseException]] = []
        oldest_allowed = utcnow() - timedelta(seconds=self.cfg.cdc_park_max_seconds)
        with session_scope() as s:
            for k in keys:
                exc = errors.get(k.key_hash)
                if exc is None:
                    continue
                row = s.query(CdcParkedKey).filter_by(migration_id=self.mid, key_hash=k.key_hash).one()
                assert k.first_seen_at is not None
                if not is_order_dependent(exc) or _utc(k.first_seen_at) <= oldest_allowed:
                    expired.append((k, exc))
                else:
                    cdc_ledger.postpone(row, _describe(exc), base_delay=self.cfg.cdc_retry_base_delay)
        self._store(settled, [], expired)
        if expired:  # the dead letters are stored; now the keys may leave the parking list
            with session_scope() as s:
                gone = {k.key_hash: source_order(k.log_file, k.log_pos) for k, _ in expired}
                self.parked -= cdc_ledger.unpark(s, self.mid, gone)
        return len(settled)

    # ------------------------------------------------------------------ schema
    def _check_shape(self, table: str, columns: list[str]) -> str:
        """Compare the columns in a file with the approved ones: ``ok``, ``paused`` or ``from_source``."""
        known = set(self.to_select[table])
        optional = {c for t, c in self.ignored | self.generated if t == table}
        if known - optional == set(columns) - optional:
            return "ok"
        if self._check_schema(only=table):
            return "paused"
        # The source matches the approved schema again, so this file was written before the change. Its events only say
        # which rows changed; the values come from the source.
        return "from_source"

    def _check_schema(self, only: str | None = None) -> bool:
        drift = find_drift(self.source, self.ddl, [only] if only else list(self.specs))
        for d in drift.values():
            with session_scope() as s:
                new = cdc_ledger.raise_issue(
                    s, self.mid, table=d.table, kind=d.kind, action=d.action, detail=d.detail, pauses_table=True
                )
            if new:
                self._log("ERROR", f"Schema of {d.table} changed on the source ({d.detail}); the table is paused")
        return bool(drift)

    def _check_target_columns(self) -> None:
        columns = self.target.list_columns()
        missing = [f"{t}.{c}" for t, spec in self.specs.items() for c in spec.columns if c not in columns.get(t, {})]
        if missing:
            raise CdcConsistencyError(f"The target lacks {', '.join(missing[:10])}. Deploy the approved schema first.")

    def _close_solved_issues(self) -> None:
        """An added column is solved once the approved schema contains it. Everything else needs a reload."""
        drift = find_drift(self.source, self.ddl, list(self.specs))
        with session_scope() as s:
            cdc_ledger.resolve_table_issues(
                s, self.mid, [t for t in self.specs if t not in drift], actor="cdc_consumer",
                note="The approved schema matches the source again", kinds={"column_added"},
            )

    def _compare_row_counts(self) -> None:
        """TRUNCATE leaves no events. When nothing is waiting, a lasting difference in row counts reveals it."""
        every = self.cfg.cdc_row_count_interval_seconds
        if every <= 0 or self.parked or not self._due("counts", every):
            return
        for t in self.specs:
            diff = self.target.count(t) - self.source.count(t)
            if diff and self._count_diffs.get(t) == diff:
                with session_scope() as s:
                    cdc_ledger.raise_issue(
                        s, self.mid, table=t, kind="row_count", action="reload", pauses_table=False,
                        detail=f"The target has {abs(diff)} {'more' if diff > 0 else 'fewer'} row(s) than the source in "
                        "two checks in a row. TRUNCATE and dropped partitions cause this.",
                    )
            elif not diff:
                with session_scope() as s:
                    cdc_ledger.resolve_table_issues(
                        s, self.mid, [t], actor="cdc_consumer", note="Row counts match again", kinds={"row_count"}
                    )
            self._count_diffs[t] = diff

    # ------------------------------------------------------------------ health
    def _check_stream(self) -> None:
        with session_scope() as s:
            row = cdc_stream.refresh(s, self.mid, self.pipeline)
        assert row is not None
        cdc_stream.check_same_server(self.source, row)
        self.stream = row

    def _is_probe(self, ev: ChangeEvent) -> bool:
        return bool(self.cfg.cdc_probe_table) and ev.table == self.cfg.cdc_probe_table

    def _write_probe(self) -> None:
        table = self.cfg.cdc_probe_table
        if not table or self.stream.state != "RUNNING" or not self._due("probe", self.cfg.cdc_probe_interval_seconds):
            return
        token = uuid.uuid4().hex
        try:
            self.source.write_probe(table, token)
        except Exception as exc:  # noqa: BLE001  (a frozen source refuses writes)
            self._log("WARNING", f"Could not write the CDC probe row: {type(exc).__name__}: {exc}")
            return
        self._probes[token] = time.time()

    def _see_probe(self, ev: ChangeEvent) -> None:
        sent = self._probes.pop(str(ev.payload.get("token")), None)
        if sent is not None and not ev.is_delete and (self._probe_seen_at is None or sent > self._probe_seen_at):
            self._probe_latency, self._probe_seen_at = time.time() - sent, sent
            self._probes = {t: w for t, w in self._probes.items() if w > sent}

    def lag_seconds(self) -> float | None:
        """Age of the oldest change known to be missing on the target. None while that is unknown."""
        now = time.time()
        waiting = [now - _utc(self.backlog_since).timestamp()] if self.backlog_since else []
        if self.cfg.cdc_probe_table:
            if self._probes:
                waiting.append(now - min(self._probes.values()))
            elif self._probe_latency is None:
                return max(waiting) if waiting else None
            return max([*waiting, self._probe_latency or 0.0])
        fresh = self.stream.freshness_seconds
        if fresh is None and not waiting:
            return None
        return max([*waiting, fresh or 0.0])

    def _on_retry(self, attempt: int, exc: BaseException, delay: float) -> None:
        self.stats["retries"] += 1

    def _on_outage(self, exc: BaseException, elapsed: float) -> None:
        self._heartbeat("degraded", force=True)
        self._log("WARNING", f"CDC waits for a service to return ({elapsed:.0f}s so far): {type(exc).__name__}: {exc}")

    def _heartbeat(self, status: str, *, force: bool = False) -> None:
        if not (self._due("heartbeat", self.cfg.cdc_heartbeat_interval_seconds) or force):
            return
        now = time.monotonic()
        while self._recent and self._recent[0][0] < now - 30.0:
            self._recent.popleft()
        lag = self.lag_seconds()
        if status == "running" and self.stream.state not in ("RUNNING", "PAUSED", "DRAINING"):
            status = "degraded"
        with session_scope() as s:
            files = cdc_ledger.file_summary(s, self.mid)
            record_heartbeat(
                s,
                self.mid,
                {
                    "connector": CONNECTOR,
                    "status": status,
                    "binlog_file": self.newest[0] if self.newest else None,
                    "binlog_pos": self.newest[1] if self.newest else None,
                    "last_event_at": self.last_event_at.isoformat() if self.last_event_at else None,
                    "lag_seconds": round(lag, 3) if lag is not None else None,
                    "events_applied": self.stats["applied"],
                    "events_per_sec": round(sum(n for _, n in self._recent) / min(30.0, max(1.0, now - self._started)), 2),
                    "errors": self.stats["errors"],
                    "dlq_count": len(self.dead),
                    "tables": self.tables,
                    "checkpoint": {
                        "durable": True,
                        "files_applied": files["applied"],
                        "files_waiting": files["waiting"],
                        "parked_keys": len(self.parked),
                        "stream_state": self.stream.state,
                    },
                },
            )

    def _log(self, level: str, message: str, data: dict[str, Any] | None = None) -> None:
        log_event(self.mid, level, "cdc_consumer", message, job_id=self.job_id, data=data)

    def _summary(self, status: str, stopped: bool) -> dict[str, Any]:
        with session_scope() as s:
            files = cdc_ledger.file_summary(s, self.mid)
            issues = [cdc_ledger.serialize_issue(i) for i in cdc_ledger.open_issues(s, self.mid)]
        out = {
            "status": status,
            "stopped_by_request": stopped,
            "connector": CONNECTOR,
            "events_applied": self.stats["applied"],
            "events_read": self.stats["read"],
            "already_applied": self.stats["stale"],
            "repaired_from_source": self.stats["repaired"],
            "commits": self.stats["commits"],
            "retries": self.stats["retries"],
            "errors": self.stats["errors"],
            "tables": self.tables,
            "files_applied": files["applied"],
            "files_waiting": files["waiting"],
            "parked_keys": len(self.parked),
            "dlq_count": len(self.dead),
            "open_issues": issues,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }
        self._log("INFO", f"Managed CDC {status}: applied={out['events_applied']} parked={out['parked_keys']} dlq={out['dlq_count']}")
        return out


def _order_of(item: VersionedUnit | ParkedKey) -> SourceOrder:
    return item.order if isinstance(item, VersionedUnit) else source_order(item.log_file, item.log_pos)


def _describe(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"


def _utc(d: datetime) -> datetime:
    return d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d.astimezone(timezone.utc)
