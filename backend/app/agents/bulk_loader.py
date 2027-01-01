"""Bulk Migration Agent: FK-ordered, keyset-paginated, parallel, checkpointed, idempotent loader."""
from __future__ import annotations

import queue
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Callable

from sqlalchemy import select

from app.agents.values import ConversionError, from_jsonable, jsonable, make_converter
from app.config import get_settings
from app.connectors.base import SourceAdapter, TargetAdapter
from app.connectors.errors import retry_call
from app.connectors.factory import make_source
from app.db import session_scope
from app.models import BulkCheckpoint, BulkTableProgress, utcnow
from app.services import cdc_ledger, cdc_store
from app.services.events import log_event, record_metric

INT_PK_BASES = {"INT64"}
STRING_PK_BASES = {"STRING"}


class BulkPausedError(Exception):
    """Raised internally when a pause/stop is requested cleanly at a batch boundary."""


def _approx_row_bytes(row: list[Any]) -> int:
    """Fast O(1)-per-cell byte estimate without UTF-8 encoding allocations."""
    total = 0
    for v in row:
        if v is None:
            total += 4
        elif isinstance(v, str):
            total += len(v) * 2
        elif isinstance(v, (bytes, bytearray)):
            total += len(v)
        else:
            total += 16
    return total


def compute_safe_commit_batch(
    requested_batch: int,
    num_columns: int,
    live_index_count: int,
    max_mutations: int = 80000,
) -> int:
    """Cap Spanner commit batch size accounting for columns AND live secondary indexes (15% headroom)."""
    mutations_per_row = max(1, num_columns + 1 + (live_index_count * 3))
    safe_budget = max(1, int(max_mutations * 0.85))
    max_rows = max(1, safe_budget // mutations_per_row)
    return max(1, min(requested_batch, max_rows))


def _build_partitions(lo: int, hi: int, n_parts: int) -> list[tuple[int, int]]:
    span = hi - lo + 1
    if n_parts <= 1 or span <= n_parts:
        return [(lo, hi)]
    step = (span + n_parts - 1) // n_parts
    parts: list[tuple[int, int]] = []
    cur = lo
    while cur <= hi:
        end = min(hi, cur + step - 1)
        parts.append((cur, end))
        cur = end + 1
    return parts


class BulkMigrationAgent:
    """Transfers historical rows from SourceAdapter -> TargetAdapter with checkpoints and metrics."""

    def run(
        self,
        migration_id: str,
        ddl_artifact: dict[str, Any],
        target: TargetAdapter,
        *,
        source_options: dict[str, Any] | None = None,
        job_id: str | None = None,
        tables_filter: list[str] | None = None,
        batch_size: int | None = None,
        fetch_size: int | None = None,
        workers: int | None = None,
        partitions_per_table: int | None = None,
        reset_checkpoints: bool = False,
        remove_extra_rows: bool = False,
        should_stop: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        cfg = get_settings()
        batch_size = batch_size or cfg.bulk_batch_size
        fetch_size = fetch_size or max(batch_size, cfg.bulk_fetch_size)
        workers = max(1, workers or cfg.bulk_workers)
        partitions_per_table = max(1, partitions_per_table or cfg.bulk_partitions_per_table)
        should_stop = should_stop or (lambda: False)
        source_options = source_options or {}

        table_mappings: dict[str, dict[str, Any]] = ddl_artifact.get("table_mappings", {})
        load_levels: list[list[str]] = ddl_artifact.get("load_levels") or [[t] for t in table_mappings.keys()]
        filter_set = {t.lower() for t in tables_filter} if tables_filter else None

        # Capture source binlog boundary before starting snapshot reads (Section 9 & 10.6)
        probe_src: SourceAdapter = make_source(source_options)
        try:
            start_binlog = probe_src.binlog_position()
        except Exception:  # noqa: BLE001
            start_binlog = None

        ordered_tables: list[str] = []
        for lvl in load_levels:
            for t in lvl:
                if t in table_mappings and (filter_set is None or t.lower() in filter_set):
                    ordered_tables.append(t)

        # Prepare progress & checkpoint rows. The boundary is stored in the same transaction, before any row is copied.
        run_start_binlog = start_binlog
        start_binlog = self._init_plan(
            migration_id, ordered_tables, table_mappings, probe_src,
            partitions_per_table=partitions_per_table,
            batch_size=batch_size,
            reset_checkpoints=reset_checkpoints,
            full_restart=reset_checkpoints and filter_set is None,
            start_binlog=start_binlog,
            job_id=job_id,
        )
        probe_src.close()

        log_event(
            migration_id, "INFO", "bulk_loader",
            f"Bulk migration starting for {len(ordered_tables)} tables (workers={workers}, batch={batch_size}, fetch={fetch_size}, partitions={partitions_per_table})",
            job_id=job_id,
            data={"tables": ordered_tables, "binlog_start": start_binlog, "batch_size": batch_size, "fetch_size": fetch_size, "workers": workers},
        )

        started_wall = time.monotonic()
        total_copied = 0
        total_bytes = 0
        total_retries = 0
        total_rejected = 0
        rejected_samples: list[dict[str, Any]] = []
        paused = False

        # Process FK levels sequentially (parents before children); partitions within each table run in parallel
        for level in load_levels:
            level_tables = [t for t in level if t in ordered_tables]
            for tname in level_tables:
                if should_stop():
                    paused = True
                    break
                res = self._migrate_table(
                    migration_id=migration_id,
                    table_name=tname,
                    mapping=table_mappings[tname],
                    target=target,
                    source_options=source_options,
                    batch_size=batch_size,
                    fetch_size=fetch_size,
                    workers=workers,
                    job_id=job_id,
                    should_stop=should_stop,
                )
                total_copied += res["rows_copied"]
                total_bytes += res["bytes_copied"]
                total_retries += res["retries"]
                total_rejected += res["rejected_rows"]
                rejected_samples.extend(res["rejected_samples"][:10])
                if res["paused"]:
                    paused = True
                    break
            if paused:
                break

        removed_rows = 0
        if remove_extra_rows and not paused:
            for tname in reversed(ordered_tables):  # children before parents
                removed_rows += self._remove_extra_rows(
                    tname, table_mappings[tname], source_options, target, should_stop, eff_chunk=min(batch_size, 500)
                )
            if should_stop():
                paused = True
        if reset_checkpoints and not paused:
            kinds = {"schema_changed", "column_added"} | ({"row_count"} if remove_extra_rows else set())
            with session_scope() as s:
                cdc_ledger.resolve_table_issues(
                    s, migration_id, ordered_tables, actor="bulk_loader", note="Table was loaded again", kinds=kinds
                )

        elapsed = max(0.001, time.monotonic() - started_wall)
        overall_rps = round(total_copied / elapsed, 2)
        overall_mbps = round((total_bytes / (1024 * 1024)) / elapsed, 3)
        record_metric(migration_id, "bulk_overall_rows_per_sec", overall_rps)
        record_metric(migration_id, "bulk_overall_mb_per_sec", overall_mbps)

        summary = {
            "started_binlog": start_binlog,  # first run's boundary: where CDC must start
            "run_started_binlog": run_start_binlog,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "paused": paused,
            "tables_processed": len(ordered_tables),
            "rows_copied_this_run": total_copied,
            "bytes_copied_this_run": total_bytes,
            "elapsed_seconds": round(elapsed, 2),
            "rows_per_sec": overall_rps,
            "mb_per_sec": overall_mbps,
            "retries": total_retries,
            "rejected_rows": total_rejected,
            "rejected_samples": rejected_samples[:50],
            "extra_rows_removed": removed_rows,
        }
        log_event(
            migration_id,
            "WARNING" if paused else "INFO",
            "bulk_loader",
            f"Bulk migration {'paused' if paused else 'finished'}: {total_copied:,} rows in {elapsed:.1f}s ({overall_rps:.0f} rows/s)",
            job_id=job_id,
            data={"paused": paused, "rows_per_sec": overall_rps, "retries": total_retries, "rejected": total_rejected},
        )
        return summary

    # ------------------------------------------------------------------ plan / checkpoints
    def _init_plan(
        self,
        migration_id: str,
        ordered_tables: list[str],
        table_mappings: dict[str, dict[str, Any]],
        source: SourceAdapter,
        *,
        partitions_per_table: int,
        batch_size: int,
        reset_checkpoints: bool,
        full_restart: bool,
        start_binlog: dict[str, Any] | None,
        job_id: str | None,
    ) -> dict[str, Any] | None:
        with session_scope() as session:
            boundary = cdc_store.ensure_bulk_boundary(
                session, migration_id, start_binlog, restart=full_restart, job_id=job_id
            )
            if reset_checkpoints:
                cdc_store.supersede_tables(session, migration_id, ordered_tables, "Table is being reloaded in full")
                if start_binlog and start_binlog.get("file"):
                    cdc_ledger.set_table_boundaries(session, migration_id, ordered_tables, start_binlog)
                for cp in session.scalars(select(BulkCheckpoint).where(BulkCheckpoint.migration_id == migration_id)):
                    if cp.table_name in ordered_tables:
                        session.delete(cp)
                for tp in session.scalars(select(BulkTableProgress).where(BulkTableProgress.migration_id == migration_id)):
                    if tp.table_name in ordered_tables:
                        session.delete(tp)
                session.flush()

            for order_idx, tname in enumerate(ordered_tables):
                mapping = table_mappings[tname]
                existing_tp = session.scalar(
                    select(BulkTableProgress).where(
                        BulkTableProgress.migration_id == migration_id,
                        BulkTableProgress.table_name == tname,
                    )
                )
                if existing_tp and existing_tp.status == "completed":
                    continue

                total_rows = source.count(tname)
                if existing_tp is None:
                    existing_tp = BulkTableProgress(
                        migration_id=migration_id,
                        table_name=tname,
                        load_order=order_idx,
                        status="pending",
                        total_rows=total_rows,
                    )
                    session.add(existing_tp)
                else:
                    existing_tp.total_rows = total_rows
                    existing_tp.load_order = order_idx
                    if existing_tp.status in ("failed", "paused"):
                        existing_tp.status = "pending"

                existing_cps = list(
                    session.scalars(
                        select(BulkCheckpoint).where(
                            BulkCheckpoint.migration_id == migration_id,
                            BulkCheckpoint.table_name == tname,
                        )
                    )
                )
                if existing_cps:
                    continue

                pk_cols: list[str] = mapping["primary_key"]
                col_by_name = {c["name"]: c for c in mapping["columns"]}
                single_int_pk = (
                    not mapping.get("synthetic_pk")
                    and len(pk_cols) == 1
                    and col_by_name.get(pk_cols[0], {}).get("target_base") in INT_PK_BASES
                )

                if total_rows == 0:
                    session.add(BulkCheckpoint(migration_id=migration_id, table_name=tname, partition_id=0, status="completed"))
                elif single_int_pk and total_rows > batch_size * 2 and partitions_per_table > 1:
                    lo, hi = source.pk_min_max(tname, pk_cols[0])
                    if lo is not None and hi is not None:
                        for pid, (p_lo, p_hi) in enumerate(_build_partitions(int(lo), int(hi), partitions_per_table)):
                            session.add(
                                BulkCheckpoint(
                                    migration_id=migration_id,
                                    table_name=tname,
                                    partition_id=pid,
                                    lower_bound=p_lo,
                                    upper_bound=p_hi,
                                    status="pending",
                                )
                            )
                    else:
                        session.add(BulkCheckpoint(migration_id=migration_id, table_name=tname, partition_id=0, status="pending"))
                else:
                    session.add(BulkCheckpoint(migration_id=migration_id, table_name=tname, partition_id=0, status="pending"))
        return boundary

    def _remove_extra_rows(
        self, table: str, mapping: dict[str, Any], source_options: dict[str, Any], target: TargetAdapter,
        should_stop: Callable[[], bool], *, eff_chunk: int,
    ) -> int:
        """Delete target rows whose key no longer exists in the source, which is what TRUNCATE leaves behind.

        CDC is stopped meanwhile. A row inserted into the source after its key was checked is written again by its own
        change event, which is newer than the table's boundary.
        """
        if mapping.get("synthetic_pk"):
            raise ValueError(f"Extra rows of {table} cannot be found because the table has no primary key.")
        by_name = {c["name"]: c for c in mapping["columns"]}
        pk = list(mapping["primary_key"])
        convert = [make_converter(by_name[p]["conversion"], nullable=False, column=f"{table}.{p}") for p in pk]
        types = [by_name[p]["target_base"] for p in pk]
        string_pk = [t in STRING_PK_BASES for t in types]
        removed = 0
        cursor: tuple[Any, ...] | None = None  # last key read, as the source and as the target write it
        start: tuple[Any, ...] | None = None
        source = make_source(source_options)
        try:
            while not should_stop():
                rows = source.fetch_chunk(
                    table, pk, pk, after=cursor, limit=eff_chunk, binary_order=True, string_pk=string_pk
                )
                present = {tuple(fn(v) for fn, v in zip(convert, r)) for r in rows}
                until = tuple(fn(v) for fn, v in zip(convert, rows[-1])) if rows else None
                while not should_stop():  # target keys in (start, until]; after the last source row there is no end
                    keys = [tuple(k) for k in target.fetch_range(table, pk, pk, types, after=start, until=until, limit=eff_chunk)]
                    extra = [list(k) for k in keys if k not in present]
                    if extra:
                        target.delete_keys(table, extra)
                        removed += len(extra)
                    if len(keys) < eff_chunk:
                        break
                    start = keys[-1]
                if not rows:
                    break
                cursor, start = tuple(rows[-1]), until
        finally:
            source.close()
        return removed

    # ------------------------------------------------------------------ table & partition execution
    def _migrate_table(
        self,
        *,
        migration_id: str,
        table_name: str,
        mapping: dict[str, Any],
        target: TargetAdapter,
        source_options: dict[str, Any],
        batch_size: int,
        fetch_size: int,
        workers: int,
        job_id: str | None,
        should_stop: Callable[[], bool],
    ) -> dict[str, Any]:
        with session_scope() as session:
            tp = session.scalar(
                select(BulkTableProgress).where(
                    BulkTableProgress.migration_id == migration_id,
                    BulkTableProgress.table_name == table_name,
                )
            )
            if tp is None or tp.status == "completed":
                return {"rows_copied": 0, "bytes_copied": 0, "retries": 0, "rejected_rows": 0, "rejected_samples": [], "paused": False}

            cps = list(
                session.scalars(
                    select(BulkCheckpoint)
                    .where(
                        BulkCheckpoint.migration_id == migration_id,
                        BulkCheckpoint.table_name == table_name,
                        BulkCheckpoint.status != "completed",
                    )
                    .order_by(BulkCheckpoint.partition_id)
                )
            )
            if not cps:
                tp.status = "completed"
                tp.finished_at = utcnow()
                return {"rows_copied": 0, "bytes_copied": 0, "retries": 0, "rejected_rows": 0, "rejected_samples": [], "paused": False}

            tp.status = "running"
            if tp.started_at is None:
                tp.started_at = utcnow()
            tp.last_error = None
            total_rows = tp.total_rows
            prior_copied = tp.rows_copied

        cfg = get_settings()
        cols_meta = [c for c in mapping["columns"] if not c.get("is_generated")]
        src_col_names = [c["name"] for c in cols_meta]
        synthetic_pk = bool(mapping.get("synthetic_pk"))
        target_col_names = (["_migration_row_id"] if synthetic_pk else []) + src_col_names
        pk_cols: list[str] = mapping["primary_key"] if not synthetic_pk else src_col_names[:1]
        col_index = {name: i for i, name in enumerate(src_col_names)}
        pk_indices = [col_index[c] for c in pk_cols if c in col_index]
        converters = [make_converter(c["conversion"], nullable=c["nullable"], column=f"{table_name}.{c['name']}") for c in cols_meta]
        string_pk = [any(c["name"] == p and c["target_base"] in STRING_PK_BASES for c in cols_meta) for p in pk_cols]

        # Compute safe Spanner commit batch accounting for columns + live secondary indexes on target
        try:
            live_idx_count = sum(1 for _idx, tbl in target.list_indexes().items() if tbl.lower() == table_name.lower())
        except Exception:  # noqa: BLE001
            live_idx_count = 0
        eff_batch = compute_safe_commit_batch(
            batch_size, len(target_col_names), live_idx_count, max_mutations=cfg.spanner_max_mutations
        )
        eff_fetch = max(eff_batch, fetch_size)

        lock = threading.Lock()
        stats = {
            "rows_copied": 0,
            "bytes_copied": 0,
            "batches": 0,
            "retries": 0,
            "rejected_rows": 0,
            "rejected_samples": [],
            "paused": False,
        }
        t_start = time.monotonic()
        last_metric_t = t_start

        def run_partition(cp_id: int) -> None:
            nonlocal last_metric_t
            with session_scope() as s:
                cp = s.get(BulkCheckpoint, cp_id)
                if cp is None or cp.status == "completed":
                    return
                cp.status = "running"
                lower = cp.lower_bound
                upper = cp.upper_bound
                initial_cursor = from_jsonable(cp.last_pk) if cp.last_pk is not None else None

            def _on_retry(attempt: int, exc: BaseException, delay: float) -> None:
                with lock:
                    stats["retries"] += 1
                log_event(
                    migration_id, "WARNING", "bulk_loader",
                    f"Transient error on {table_name} (attempt {attempt}, retry in {delay:.2f}s): {type(exc).__name__}",
                    job_id=job_id,
                )

            # Bounded 1-chunk producer-consumer pipeline: producer exclusively owns MySQLSource
            # so MySQL fetches overlap with Spanner commits without sharing connections across threads.
            chunk_q: queue.Queue[tuple[str, Any]] = queue.Queue(maxsize=1)
            stop_ev = threading.Event()

            def _producer() -> None:
                src: SourceAdapter = make_source(source_options)
                prod_cursor = initial_cursor
                try:
                    while not stop_ev.is_set() and not should_stop():
                        def _fetch(cur=prod_cursor):
                            return src.fetch_chunk(
                                table_name,
                                src_col_names,
                                pk_cols,
                                after=cur,
                                lower=lower,
                                upper=upper,
                                limit=eff_fetch,
                                binary_order=True,
                                string_pk=string_pk,
                            )

                        raw_rows = retry_call(
                            _fetch,
                            max_retries=cfg.bulk_max_retries,
                            base_delay=cfg.bulk_retry_base_delay,
                            on_retry=_on_retry,
                            should_stop=lambda: stop_ev.is_set() or should_stop(),
                        )
                        if not raw_rows:
                            chunk_q.put(("eof", None))
                            return
                        prod_cursor = [raw_rows[-1][i] for i in pk_indices]
                        while not stop_ev.is_set():
                            try:
                                chunk_q.put(("rows", raw_rows), timeout=0.5)
                                break
                            except queue.Full:
                                if should_stop():
                                    stop_ev.set()
                                    return
                except BaseException as exc:  # noqa: BLE001
                    if not stop_ev.is_set():
                        chunk_q.put(("error", exc))
                finally:
                    src.close()

            def _flush_checkpoint(last_cursor: Any, rows_delta: int, bytes_delta: int, batches_delta: int) -> None:
                nonlocal last_metric_t
                with lock:
                    stats["rows_copied"] += rows_delta
                    stats["bytes_copied"] += bytes_delta
                    stats["batches"] += batches_delta
                    copied_now = prior_copied + stats["rows_copied"]
                    elapsed_now = max(0.001, time.monotonic() - t_start)
                    rps = round(stats["rows_copied"] / elapsed_now, 2)
                    eta = round(max(0, total_rows - copied_now) / rps, 1) if rps > 0 and total_rows > copied_now else 0.0
                    retries_now = stats["retries"]
                    rejected_now = stats["rejected_rows"]
                    emit_metric = (time.monotonic() - last_metric_t) >= 5.0
                    if emit_metric:
                        last_metric_t = time.monotonic()

                with session_scope() as s:
                    cp = s.get(BulkCheckpoint, cp_id)
                    if cp:
                        if last_cursor is not None:
                            cp.last_pk = jsonable(last_cursor)
                        cp.rows_copied += rows_delta
                    tp_row = s.scalar(
                        select(BulkTableProgress).where(
                            BulkTableProgress.migration_id == migration_id,
                            BulkTableProgress.table_name == table_name,
                        )
                    )
                    if tp_row:
                        tp_row.rows_copied = max(tp_row.rows_copied, copied_now)
                        tp_row.bytes_copied += bytes_delta
                        tp_row.batches_committed += batches_delta
                        tp_row.retries = max(tp_row.retries, retries_now)
                        tp_row.rejected_rows = max(tp_row.rejected_rows, rejected_now)
                        tp_row.rows_per_sec = rps
                        tp_row.eta_seconds = eta

                if emit_metric:
                    record_metric(migration_id, "bulk_rows_per_sec", rps, {"table": table_name})
                    mbps = round((stats["bytes_copied"] / (1024 * 1024)) / elapsed_now, 3)
                    record_metric(migration_id, "bulk_mb_per_sec", mbps, {"table": table_name})

            prod_thread = threading.Thread(target=_producer, name=f"prefetch-{table_name}-p{cp_id}", daemon=True)
            prod_thread.start()
            try:
                while True:
                    if should_stop():
                        stop_ev.set()
                        with lock:
                            stats["paused"] = True
                        return

                    try:
                        kind, payload = chunk_q.get(timeout=0.5)
                    except queue.Empty:
                        if not prod_thread.is_alive():
                            if should_stop():
                                with lock:
                                    stats["paused"] = True
                                return
                            break
                        continue

                    if kind == "error":
                        raise payload
                    if kind == "eof":
                        with session_scope() as s:
                            cp = s.get(BulkCheckpoint, cp_id)
                            if cp:
                                cp.status = "completed"
                        return

                    raw_rows = payload
                    chunk_rows_committed = 0
                    chunk_bytes_committed = 0
                    chunk_batches_committed = 0
                    last_committed_cursor = None

                    # Process fetched chunk in Spanner-optimal commit sub-batches
                    for offset in range(0, len(raw_rows), eff_batch):
                        if should_stop():
                            stop_ev.set()
                            if chunk_rows_committed > 0:
                                _flush_checkpoint(last_committed_cursor, chunk_rows_committed, chunk_bytes_committed, chunk_batches_committed)
                            with lock:
                                stats["paused"] = True
                            return

                        slice_raw = raw_rows[offset : offset + eff_batch]
                        converted: list[list[Any]] = []
                        slice_bytes = 0
                        for raw in slice_raw:
                            try:
                                row = [conv(val) for conv, val in zip(converters, raw)]
                                if synthetic_pk:
                                    row = [str(uuid.uuid4())] + row
                                converted.append(row)
                                slice_bytes += _approx_row_bytes(row)
                            except ConversionError as exc:
                                pk_desc = [str(raw[i]) for i in pk_indices]
                                with lock:
                                    stats["rejected_rows"] += 1
                                    if len(stats["rejected_samples"]) < 20:
                                        stats["rejected_samples"].append(
                                            {"table": table_name, "pk": pk_desc, "reason": str(exc)}
                                        )
                                    rej_now = stats["rejected_rows"]
                                if rej_now > cfg.bulk_max_rejects_per_table:
                                    raise RuntimeError(
                                        f"Table {table_name} exceeded max rejected rows ({cfg.bulk_max_rejects_per_table}): {exc}"
                                    ) from exc

                        if converted:
                            sub_batches = (
                                [converted]
                                if slice_bytes <= cfg.spanner_max_commit_bytes
                                else self._split_by_bytes(converted, cfg.spanner_max_commit_bytes)
                            )
                            for sub in sub_batches:
                                retry_call(
                                    lambda b=sub: target.write_rows(table_name, target_col_names, b),
                                    max_retries=cfg.bulk_max_retries,
                                    base_delay=cfg.bulk_retry_base_delay,
                                    on_retry=_on_retry,
                                    should_stop=should_stop,
                                )
                                chunk_batches_committed += 1
                            chunk_rows_committed += len(converted)
                            chunk_bytes_committed += slice_bytes

                        last_committed_cursor = [slice_raw[-1][i] for i in pk_indices]

                    _flush_checkpoint(last_committed_cursor, chunk_rows_committed, chunk_bytes_committed, chunk_batches_committed)
            except Exception:  # noqa: BLE001
                stop_ev.set()
                with session_scope() as s:
                    cp = s.get(BulkCheckpoint, cp_id)
                    if cp and cp.status != "completed":
                        cp.status = "failed"
                raise
            finally:
                stop_ev.set()
                # Unblock producer if it is waiting to enqueue into full queue
                try:
                    chunk_q.get_nowait()
                except queue.Empty:
                    pass
                prod_thread.join(timeout=5.0)

        cp_ids = [cp.id for cp in cps]
        n_threads = min(workers, len(cp_ids))
        error: BaseException | None = None
        if n_threads == 1:
            try:
                for cid in cp_ids:
                    run_partition(cid)
            except BaseException as exc:  # noqa: BLE001
                error = exc
        else:
            with ThreadPoolExecutor(max_workers=n_threads) as pool:
                futs = [pool.submit(run_partition, cid) for cid in cp_ids]
                for fut in as_completed(futs):
                    try:
                        fut.result()
                    except BaseException as exc:  # noqa: BLE001
                        if error is None:
                            error = exc

        with session_scope() as session:
            tp = session.scalar(
                select(BulkTableProgress).where(
                    BulkTableProgress.migration_id == migration_id,
                    BulkTableProgress.table_name == table_name,
                )
            )
            if tp:
                tp.rows_copied = prior_copied + stats["rows_copied"]
                tp.retries = max(tp.retries, stats["retries"])
                tp.rejected_rows = max(tp.rejected_rows, stats["rejected_rows"])
                if error is not None:
                    tp.status = "failed"
                    tp.last_error = str(error)[:1000]
                elif stats["paused"]:
                    tp.status = "paused"
                else:
                    tp.status = "completed"
                    tp.eta_seconds = 0.0
                    tp.finished_at = utcnow()

        if error is not None:
            raise error

        return stats

    @staticmethod
    def _split_by_bytes(rows: list[list[Any]], max_bytes: int) -> list[list[list[Any]]]:
        chunks: list[list[list[Any]]] = []
        cur: list[list[Any]] = []
        cur_bytes = 0
        for r in rows:
            rb = _approx_row_bytes(r)
            if cur and cur_bytes + rb > max_bytes:
                chunks.append(cur)
                cur = [r]
                cur_bytes = rb
            else:
                cur.append(r)
                cur_bytes += rb
        if cur:
            chunks.append(cur)
        return chunks
