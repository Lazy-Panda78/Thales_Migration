"""Repairs dead-lettered CDC rows from the source of truth.

A dead letter stores the row's key, not its old values. Replaying re-reads that key from the source and makes the target
match: upsert the current row, or delete the target row when the source no longer has it. That is idempotent and cannot
bring back an outdated value, and a CDC run that later resumes from its checkpoint converges on the same result.

CDC must not be writing at the same time; the job dispatcher enforces that.
"""
from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

from sqlalchemy import select

from app.agents.cdc_agent import TableCdcSpec, build_table_specs, plan_row
from app.agents.cdc_transactions import CdcStopRequested, RowUnit, TransactionApplier
from app.agents.values import from_jsonable, jsonable
from app.config import get_settings
from app.connectors.base import SourceAdapter, TargetAdapter
from app.connectors.errors import is_transient, retry_call
from app.db import session_scope
from app.models import CdcDeadLetter, CdcStream
from app.services import cdc_store
from app.services.events import log_event


class DeadLetterReplayAgent:
    def run(
        self,
        migration_id: str,
        ddl_artifact: dict[str, Any] | None,
        source: SourceAdapter,
        target: TargetAdapter,
        *,
        ids: Sequence[int] | None = None,
        actor: str = "operator",
        job_id: str | None = None,
        should_stop: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        cfg = get_settings()
        should_stop = should_stop or (lambda: False)
        specs = build_table_specs(ddl_artifact)
        with session_scope() as s:
            stream, scope = s.get(CdcStream, migration_id), cdc_store.version_scope(s, migration_id)
        repairer = None
        if stream is not None:
            # Managed CDC delivers changes in any order, so a repaired row needs a version like every other row.
            from app.agents.cdc_consumer import RowRepairer, make_applier

            target.ensure_version_table()
            repairer = RowRepairer(
                source, specs, make_applier(target, scope, specs, outage_max_seconds=0, should_stop=should_stop)
            )
        applier = TransactionApplier(
            target,
            max_retries=cfg.cdc_max_retries,
            base_delay=cfg.cdc_retry_base_delay,
            outage_max_seconds=0,  # an operator is waiting: report an outage after the normal retries
            should_stop=should_stop,
        )
        with session_scope() as s:
            stmt = select(CdcDeadLetter.id).where(
                CdcDeadLetter.migration_id == migration_id, CdcDeadLetter.status == "pending"
            )
            if ids is not None:
                stmt = stmt.where(CdcDeadLetter.id.in_(list(ids)))
            todo = list(s.scalars(stmt.order_by(CdcDeadLetter.id.asc())))

        replayed: list[int] = []
        failed: list[dict[str, Any]] = []
        stopped = False
        for entry_id in todo:
            if should_stop():
                stopped = True
                break
            with session_scope() as s:
                dl = s.get(CdcDeadLetter, entry_id)
                if dl is None or dl.status != "pending":
                    continue
                table, source_pk = dl.table_name, list(dl.source_pk)
            try:
                if repairer is not None and stream is not None:
                    action = self._repair_versioned(repairer, dl, stream)
                else:
                    action = self._repair(specs, source, applier, table, source_pk)
                error = None
            except CdcStopRequested:
                stopped = True
                break
            except _NotReplayable as exc:
                error = str(exc)
            with session_scope() as s:
                dl = s.get(CdcDeadLetter, entry_id)
                assert dl is not None
                dl.attempts += 1
                if error is None:
                    cdc_store.resolve(dl, "replayed", actor=actor, note=action)
                    replayed.append(entry_id)
                else:
                    dl.error = error[:2000]
                    failed.append({"id": entry_id, "table": table, "error": error})

        with session_scope() as s:
            remaining = cdc_store.pending_count(s, migration_id)
        log_event(
            migration_id,
            "WARNING" if failed else "INFO",
            "cdc_replay",
            f"Dead-letter replay: {len(replayed)} repaired, {len(failed)} still failing, {remaining} pending",
            job_id=job_id,
            data={"replayed": replayed, "failed": failed[:50]},
        )
        return {
            "replayed": len(replayed),
            "replayed_ids": replayed,
            "failed": len(failed),
            "failures": failed[:50],
            "pending": remaining,
            "stopped_by_request": stopped,
        }

    @staticmethod
    def _repair_versioned(repairer: Any, dl: CdcDeadLetter, stream: CdcStream) -> str:
        from app.agents.cdc_consumer import ParkedKey

        key = ParkedKey(
            dl.table_name, list(dl.source_pk), dl.key_hash, dl.source_op, dl.log_file or stream.start_file,
            dl.log_pos if dl.log_file and dl.log_pos is not None else stream.start_pos, dl.error,
        )
        settled, errors = repairer.repair([key])
        if dl.key_hash in settled:
            return "Copied the current source row, or removed it when the source no longer has it"
        exc = errors[dl.key_hash]
        raise _NotReplayable(f"{type(exc).__name__}: {exc}")

    def _repair(
        self,
        specs: dict[str, TableCdcSpec],
        source: SourceAdapter,
        applier: TransactionApplier,
        table: str,
        source_pk: list[Any],
    ) -> str:
        cfg = get_settings()
        spec = specs.get(table)
        if spec is None or len(spec.pk) != len(source_pk):
            raise _NotReplayable("Table or primary key is not part of the current DDL artifact")
        key = [from_jsonable(v) for v in source_pk]
        try:
            rows = retry_call(
                lambda: source.fetch_by_keys(table, list(spec.columns), list(spec.pk), [key]),
                max_retries=cfg.cdc_max_retries,
                base_delay=cfg.cdc_retry_base_delay,
            )
        except Exception as exc:  # noqa: BLE001
            if is_transient(exc):
                raise
            raise _NotReplayable(f"Source lookup failed: {type(exc).__name__}: {exc}") from exc

        current = [dict(zip(spec.columns, r)) for r in rows]
        exact = [r for r in current if [jsonable(r[p]) for p in spec.pk] == source_pk]
        if exact:
            unit = plan_row("INSERT", spec, {"values": exact[0]})[0]
            done = "Copied the current source row"
        else:
            if current and any(not isinstance(v, str) for v in source_pk):
                raise _NotReplayable("Source returned a different key than requested; repair this row manually")
            # A case-insensitive collation can return a neighbouring key; the requested one is gone either way.
            unit = plan_row("DELETE", spec, {"values": dict(zip(spec.pk, key))})[0]
            done = "Source row no longer exists; removed it from the target"
        self._apply(applier, unit)
        return done

    @staticmethod
    def _apply(applier: TransactionApplier, unit: RowUnit) -> None:
        outcome = applier.apply([unit])
        if outcome.failed:
            exc = outcome.failed[0].error
            raise _NotReplayable(f"{type(exc).__name__}: {exc}")


class _NotReplayable(Exception):
    """This entry stays pending with a new error; other entries can still be replayed."""
