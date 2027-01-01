"""Validation Agent: schema, row counts, aggregates (SUM/MIN/MAX/COUNT), chunked hashes, samples, FK orphans."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import threading
import time
from datetime import datetime, timezone
from typing import Any

from app.agents.values import (
    canonical,
    digest_to_u64,
    jsonable,
    make_converter,
    row_digest,
    values_equal,
)
from app.config import get_settings
from app.connectors.base import ROW_COUNT_KEY, AggSpec, SourceAdapter, TargetAdapter
from app.connectors.errors import retry_call
from app.connectors.factory import make_source
from app.db import session_scope
from app.models import Job
from app.services.events import log_event, record_metric

NUMERIC_BASES = {"INT64", "NUMERIC", "FLOAT64"}
TEMPORAL_BASES = {"DATE", "TIMESTAMP"}
STRING_BASES = {"STRING"}
BYTES_BASES = {"BYTES"}
U64_MASK = (1 << 64) - 1


def _build_agg_specs(columns: list[dict[str, Any]]) -> list[AggSpec]:
    specs: list[AggSpec] = []
    for c in columns:
        if c.get("is_generated"):
            continue
        name = c["name"]
        base = c["target_base"]
        specs.append(AggSpec(name, "count"))
        source_kind = str(c.get("data_type") or "").lower()
        if source_kind == "float":
            # MySQL sums the stored single-precision values, which differ from the rounded ones that a SELECT returns.
            specs.extend([AggSpec(name, "min"), AggSpec(name, "max")])
        elif source_kind == "time" and base in STRING_BASES:
            continue  # TIME(3) prints 3 decimals on MySQL and is stored with 6; the row hashes compare the value
        elif base in NUMERIC_BASES:
            specs.extend([AggSpec(name, "sum"), AggSpec(name, "min"), AggSpec(name, "max")])
        elif base in TEMPORAL_BASES:
            specs.extend([AggSpec(name, "min"), AggSpec(name, "max")])
        elif base in STRING_BASES:
            specs.append(AggSpec(name, "sum_len"))
        elif base in BYTES_BASES:
            specs.append(AggSpec(name, "sum_bytes"))
    return specs


class ValidationAgent:
    """Multi-level data validation comparing MySQL source and Cloud Spanner target."""

    def run(
        self,
        migration_id: str,
        ddl_artifact: dict[str, Any],
        source: SourceAdapter,
        target: TargetAdapter,
        *,
        source_options: dict[str, Any] | None = None,
        checks: list[str] | None = None,
        tables_filter: list[str] | None = None,
        sample_size: int | None = None,
        hash_chunk_size: int | None = None,
        hash_workers: int | None = None,
        job_id: str | None = None,
    ) -> dict[str, Any]:
        cfg = get_settings()
        enabled = set(checks or ["schema", "counts", "aggregates", "hashes", "samples", "fk_orphans"])
        sample_size = sample_size or cfg.validation_sample_size
        hash_chunk_size = hash_chunk_size or cfg.validation_hash_chunk_size
        hash_workers = max(1, int(hash_workers or cfg.validation_hash_workers))
        max_disc = cfg.validation_max_reported_discrepancies
        tol = cfg.validation_float_rel_tolerance

        table_mappings: dict[str, dict[str, Any]] = ddl_artifact.get("table_mappings", {})
        ordered_names: list[str] = []
        for lvl in ddl_artifact.get("load_levels") or []:
            for t in (lvl if isinstance(lvl, (list, tuple)) else [lvl]):
                if t in table_mappings and t not in ordered_names:
                    ordered_names.append(t)
        for t in table_mappings:
            if t not in ordered_names:
                ordered_names.append(t)
        filter_set = {t.lower() for t in tables_filter} if tables_filter else None
        selected = [t for t in ordered_names if filter_set is None or t.lower() in filter_set]

        started = time.monotonic()
        log_event(
            migration_id, "INFO", "validator",
            f"Validation starting ({sorted(enabled)}) across {len(selected)} tables",
            job_id=job_id,
        )

        # Live progress tracking (persisted to Job.progress for the dashboard status bar)
        per_table_checks = [c for c in ("counts", "aggregates", "hashes", "samples", "fk_orphans") if c in enabled]
        table_prog: dict[str, dict[str, Any]] = {
            t: {
                "table": t,
                "status": "pending",
                "pct": 0.0,
                "current_check": None,
                "checks_done": [],
                "rows_hashed": 0,
                "total_rows": None,
                "rows_per_sec": None,
            }
            for t in selected
        }
        last_flush = [0.0]
        progress_lock = threading.Lock()

        def _flush_progress(phase: str, current_table: str | None = None, *, force: bool = False) -> None:
            if not job_id:
                return
            with progress_lock:
                now_m = time.monotonic()
                if not force and (now_m - last_flush[0]) < 1.0:
                    return
                last_flush[0] = now_m
                n_tbl = max(1, len(selected))
                avg_pct = sum(float(tp["pct"]) for tp in table_prog.values()) / n_tbl if selected else 100.0
                if "schema" in enabled and phase == "schema":
                    avg_pct = 2.0
                payload = {
                    "percent_complete": round(min(100.0, avg_pct), 2),
                    "phase": phase,
                    "current_table": current_table,
                    "tables_total": len(selected),
                    "tables_completed": sum(1 for tp in table_prog.values() if tp["status"] in ("passed", "failed")),
                    "checks_enabled": sorted(enabled),
                    "elapsed_seconds": round(now_m - started, 1),
                    "tables": [dict(table_prog[t]) for t in selected],
                }
            try:
                with session_scope() as s:
                    j = s.get(Job, job_id)
                    if j is not None:
                        j.progress = payload
            except Exception:  # noqa: BLE001
                pass

        # 1. Schema validation
        _flush_progress("schema" if "schema" in enabled else "starting", None, force=True)
        schema_res = self._validate_schema(ddl_artifact, target, selected) if "schema" in enabled else None

        # 2. Per-table validations
        table_results: list[dict[str, Any]] = []
        total_discrepancies = 0
        n_checks = max(1, len(per_table_checks))

        for tname in selected:
            mapping = table_mappings[tname]
            t_res: dict[str, Any] = {"table": tname, "passed": True, "checks": {}}
            tp = table_prog[tname]
            tp["status"] = "running"

            def _mark_check_start(chk: str) -> None:
                tp["current_check"] = chk
                done_frac = len(tp["checks_done"]) / n_checks
                tp["pct"] = round(done_frac * 100.0, 1)
                _flush_progress(chk, tname, force=True)

            def _mark_check_done(chk: str) -> None:
                if chk not in tp["checks_done"]:
                    tp["checks_done"].append(chk)
                tp["pct"] = round((len(tp["checks_done"]) / n_checks) * 100.0, 1)
                _flush_progress(chk, tname, force=True)

            if "counts" in enabled:
                _mark_check_start("counts")
                c_res = self._validate_counts(tname, source, target)
                t_res["checks"]["counts"] = c_res
                tp["total_rows"] = c_res.get("source_count")
                if not c_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += abs(c_res["diff"])
                _mark_check_done("counts")

            if "aggregates" in enabled:
                _mark_check_start("aggregates")
                a_res = self._validate_aggregates(tname, mapping, source, target, tol)
                t_res["checks"]["aggregates"] = a_res
                if not a_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += len(a_res["mismatches"])
                _mark_check_done("aggregates")

            if "hashes" in enabled:
                _mark_check_start("hashes")
                if tp["total_rows"] is None:
                    try:
                        tp["total_rows"] = source.count(tname)
                    except Exception:  # noqa: BLE001
                        tp["total_rows"] = None
                hash_start_t = time.monotonic()
                base_done = len(tp["checks_done"])

                def _on_hash_progress(rows_done: int) -> None:
                    with progress_lock:
                        if rows_done < tp["rows_hashed"]:
                            return
                        tp["rows_hashed"] = rows_done
                        el = max(0.001, time.monotonic() - hash_start_t)
                        tp["rows_per_sec"] = round(rows_done / el, 1)
                        if tp["total_rows"] and tp["total_rows"] > 0:
                            frac = min(1.0, rows_done / tp["total_rows"])
                            tp["pct"] = round(((base_done + frac) / n_checks) * 100.0, 1)
                    _flush_progress("hashes", tname)

                h_res = self._validate_hashes(
                    tname,
                    mapping,
                    source,
                    target,
                    hash_chunk_size,
                    max_disc,
                    on_progress=_on_hash_progress,
                    known_total_rows=tp["total_rows"],
                    source_options=source_options,
                    hash_workers=hash_workers,
                )
                t_res["checks"]["hashes"] = h_res
                if not h_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += h_res["discrepancy_count"]
                _mark_check_done("hashes")

            if "samples" in enabled:
                _mark_check_start("samples")
                s_res = self._validate_samples(tname, mapping, source, target, sample_size)
                t_res["checks"]["samples"] = s_res
                if not s_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += len(s_res["mismatches"])
                _mark_check_done("samples")

            if "fk_orphans" in enabled:
                _mark_check_start("fk_orphans")
                fk_res = self._validate_fk_orphans(tname, mapping, target)
                t_res["checks"]["fk_orphans"] = fk_res
                if not fk_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += fk_res["total_orphans"]
                _mark_check_done("fk_orphans")

            tp["status"] = "passed" if t_res["passed"] else "failed"
            tp["current_check"] = "done"
            tp["pct"] = 100.0
            _flush_progress("table_done", tname, force=True)
            table_results.append(t_res)

        _flush_progress("completed", None, force=True)

        elapsed = round(time.monotonic() - started, 2)
        schema_ok = schema_res["passed"] if schema_res is not None else True
        all_tables_ok = all(t["passed"] for t in table_results)
        overall_passed = schema_ok and all_tables_ok

        record_metric(migration_id, "validation_discrepancies", float(total_discrepancies))
        record_metric(migration_id, "validation_duration_seconds", elapsed)

        report = {
            "validated_at": datetime.now(timezone.utc).isoformat(),
            "elapsed_seconds": elapsed,
            "checks_run": sorted(enabled),
            "passed": overall_passed,
            "total_discrepancies": total_discrepancies,
            "schema": schema_res,
            "tables": table_results,
            "summary": {
                "tables_checked": len(table_results),
                "tables_passed": sum(1 for t in table_results if t["passed"]),
                "tables_failed": sum(1 for t in table_results if not t["passed"]),
                "schema_passed": schema_ok,
            },
        }
        log_event(
            migration_id,
            "INFO" if overall_passed else "ERROR",
            "validator",
            f"Validation {'PASSED' if overall_passed else 'FAILED'} in {elapsed}s (discrepancies={total_discrepancies})",
            job_id=job_id,
            data=report["summary"],
        )
        return report

    # ------------------------------------------------------------------ 1. Schema
    def _validate_schema(
        self, ddl_artifact: dict[str, Any], target: TargetAdapter, selected: list[str]
    ) -> dict[str, Any]:
        target_tables = target.list_tables()
        target_cols = target.list_columns()
        target_pks = target.primary_keys()
        target_indexes = target.list_indexes()
        mappings = ddl_artifact.get("table_mappings", {})

        issues: list[dict[str, Any]] = []
        for tname in selected:
            mapping = mappings[tname]
            if tname not in target_tables:
                issues.append({"table": tname, "issue": "missing_table"})
                continue
            t_cols = target_cols.get(tname, {})
            for col in mapping["columns"]:
                cname = col["name"]
                if cname not in t_cols:
                    issues.append({"table": tname, "column": cname, "issue": "missing_column"})
                    continue
                actual_base = t_cols[cname]["type"].split("(")[0].strip().upper()
                if actual_base != col["target_base"]:
                    issues.append(
                        {
                            "table": tname, "column": cname, "issue": "type_mismatch",
                            "expected": col["target_type"], "actual": t_cols[cname]["type"],
                        }
                    )
            expected_pk = mapping["primary_key"]
            actual_pk = target_pks.get(tname, [])
            if actual_pk != expected_pk:
                issues.append({"table": tname, "issue": "pk_mismatch", "expected": expected_pk, "actual": actual_pk})

        expected_indexes = [
            s["name"] for s in ddl_artifact.get("statements", [])
            if s["kind"] == "index" and s["table"] in selected
        ]
        missing_indexes = [ix for ix in expected_indexes if ix not in target_indexes]
        for ix in missing_indexes:
            issues.append({"index": ix, "issue": "missing_index"})

        return {"passed": len(issues) == 0, "issues": issues}

    # ------------------------------------------------------------------ 2. Row Counts
    def _validate_counts(self, table: str, source: SourceAdapter, target: TargetAdapter) -> dict[str, Any]:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_src = pool.submit(source.count, table)
            f_tgt = pool.submit(target.count, table)
            src_count = f_src.result()
            tgt_count = f_tgt.result()
        diff = tgt_count - src_count
        match_pct = 100.0 if src_count == tgt_count else (
            round(min(src_count, tgt_count) / max(src_count, tgt_count) * 100.0, 4) if max(src_count, tgt_count) else 0.0
        )
        return {
            "passed": diff == 0,
            "source_count": src_count,
            "target_count": tgt_count,
            "diff": diff,
            "match_pct": match_pct,
        }

    # ------------------------------------------------------------------ 3. Aggregates (SUM/MIN/MAX/COUNT/GROUP)
    def _validate_aggregates(
        self,
        table: str,
        mapping: dict[str, Any],
        source: SourceAdapter,
        target: TargetAdapter,
        float_tol: float,
    ) -> dict[str, Any]:
        cols = mapping["columns"]
        specs = _build_agg_specs(cols)
        col_types = {c["name"]: c["target_type"] for c in cols}
        col_bases = {c["name"]: c["target_base"] for c in cols}

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_src = pool.submit(source.aggregates, table, specs)
            f_tgt = pool.submit(target.aggregates, table, specs, col_types)
            src_aggs = f_src.result()
            tgt_aggs = f_tgt.result()

        comparisons: list[dict[str, Any]] = []
        mismatches: list[dict[str, Any]] = []

        # Row count first
        rc_ok = src_aggs.get(ROW_COUNT_KEY) == tgt_aggs.get(ROW_COUNT_KEY)
        if not rc_ok:
            mismatches.append(
                {
                    "metric": ROW_COUNT_KEY,
                    "source": jsonable(src_aggs.get(ROW_COUNT_KEY)),
                    "target": jsonable(tgt_aggs.get(ROW_COUNT_KEY)),
                }
            )

        for spec in specs:
            k = spec.key
            sv = src_aggs.get(k)
            tv = tgt_aggs.get(k)
            base = "INT64" if spec.kind in ("count", "sum_len", "sum_bytes") else col_bases.get(spec.column)
            ok = values_equal(sv, tv, base, float_rel_tol=float_tol)
            entry = {
                "column": spec.column,
                "kind": spec.kind,
                "source": jsonable(sv),
                "target": jsonable(tv),
                "match": ok,
            }
            comparisons.append(entry)
            if not ok:
                mismatches.append(entry)

        # Grouped counts for ENUM columns (great sanity check on distributions like order status!)
        group_checks: dict[str, Any] = {}
        enum_cols = [c for c in cols if c.get("data_type") == "enum"]
        if enum_cols:
            with ThreadPoolExecutor(max_workers=2) as pool:
                for c in enum_cols:
                    f_sg = pool.submit(source.group_counts, table, c["name"])
                    f_tg = pool.submit(target.group_counts, table, c["name"])
                    sg = {str(k): v for k, v in f_sg.result().items()}
                    tg = {str(k): v for k, v in f_tg.result().items()}
                    g_ok = sg == tg
                    group_checks[c["name"]] = {"match": g_ok, "source": sg, "target": tg}
                    if not g_ok:
                        mismatches.append({"column": c["name"], "kind": "group_counts", "source": sg, "target": tg})

        return {
            "passed": len(mismatches) == 0,
            "metrics_checked": len(comparisons) + len(group_checks),
            "mismatches": mismatches,
            "details": comparisons,
            "group_counts": group_checks,
        }

    # ------------------------------------------------------------------ 4. Chunked Hash / Checksum Validation
    def _validate_hashes(
        self,
        table: str,
        mapping: dict[str, Any],
        source: SourceAdapter,
        target: TargetAdapter,
        chunk_size: int,
        max_discrepancies: int,
        on_progress: Any = None,
        known_total_rows: int | None = None,
        source_options: dict[str, Any] | None = None,
        hash_workers: int = 1,
    ) -> dict[str, Any]:
        if mapping.get("synthetic_pk"):
            return {"passed": True, "skipped": True, "reason": "Table uses synthetic PK; hash range comparison skipped."}

        cols = [c for c in mapping["columns"] if not c.get("is_generated")]
        col_names = [c["name"] for c in cols]
        col_bases = [c["target_base"] for c in cols]
        converters = [make_converter(c["conversion"], nullable=c["nullable"], column=f"{table}.{c['name']}") for c in cols]

        pk_cols: list[str] = mapping["primary_key"]
        col_idx = {name: i for i, name in enumerate(col_names)}
        pk_indices = [col_idx[p] for p in pk_cols]
        pk_types = [cols[i]["target_type"] for i in pk_indices]
        string_pk = [cols[i]["target_base"] == "STRING" for i in pk_indices]
        int_pk = len(pk_cols) == 1 and cols[pk_indices[0]]["target_base"] == "INT64"

        # Plan disjoint INT64 PK partitions covering (-inf, +inf) with zero gaps so extra target rows
        # outside [min_pk, max_pk] or inside any partition gap are always caught.
        bounds: list[tuple[int | None, int | None]] = [(None, None)]
        if (
            int_pk
            and hash_workers > 1
            and source_options is not None
            and (known_total_rows is None or known_total_rows >= chunk_size * 2)
        ):
            lo, hi = source.pk_min_max(table, pk_cols[0])
            if lo is not None and hi is not None and int(hi) > int(lo):
                lo_i, hi_i = int(lo), int(hi)
                span = hi_i - lo_i + 1
                num_parts = min(hash_workers, span)
                step = max(1, (span + num_parts - 1) // num_parts)
                raw_bounds: list[tuple[int, int]] = []
                cur = lo_i
                while cur <= hi_i:
                    end = min(hi_i, cur + step - 1)
                    raw_bounds.append((cur, end))
                    cur = end + 1
                if len(raw_bounds) > 1:
                    bounds = [(None, raw_bounds[0][1])]
                    bounds.extend(raw_bounds[1:-1])
                    bounds.append((raw_bounds[-1][0], None))

        rows_lock = threading.Lock()
        shared_rows = [0]

        def _scan_partition(
            part_idx: int,
            p_lo: int | None,
            p_hi: int | None,
            use_dedicated_source: bool,
        ) -> dict[str, Any]:
            part_src_box = [make_source(source_options) if use_dedicated_source else source]
            p_src_xor, p_tgt_xor = 0, 0
            p_src_sum, p_tgt_sum = 0, 0
            p_src_rolling = hashlib.sha256()
            p_tgt_rolling = hashlib.sha256()
            p_chunks_checked = 0
            p_chunks_mismatched = 0
            p_rows_hashed = 0
            p_disc_count = 0
            p_discrepancies: list[dict[str, Any]] = []

            def _reconnect_source(_attempt: int, _exc: BaseException, _delay: float) -> None:
                if use_dedicated_source:
                    try:
                        part_src_box[0].close()
                    except Exception:  # noqa: BLE001
                        pass
                    part_src_box[0] = make_source(source_options)

            try:
                cursor: list[Any] | None = None
                with ThreadPoolExecutor(max_workers=1) as tgt_pool:
                    while True:
                        src_rows = retry_call(
                            lambda: part_src_box[0].fetch_chunk(
                                table,
                                col_names,
                                pk_cols,
                                after=cursor,
                                lower=p_lo,
                                upper=p_hi,
                                limit=chunk_size,
                                binary_order=True,
                                string_pk=string_pk,
                            ),
                            max_retries=4,
                            base_delay=1.0,
                            on_retry=_reconnect_source,
                        )
                        if not src_rows:
                            after_conv = (
                                [converters[i](v) for i, v in zip(pk_indices, cursor)]
                                if cursor is not None
                                else None
                            )
                            tail_tgt = retry_call(
                                lambda: target.fetch_range(
                                    table,
                                    col_names,
                                    pk_cols,
                                    pk_types,
                                    after=after_conv,
                                    lower=p_lo,
                                    upper=p_hi,
                                ),
                                max_retries=4,
                                base_delay=1.0,
                            )
                            if tail_tgt:
                                p_chunks_mismatched += 1
                                p_disc_count += len(tail_tgt)
                                for row in tail_tgt:
                                    canon = [canonical(v, b) for v, b in zip(row, col_bases)]
                                    dig = row_digest(canon)
                                    u = digest_to_u64(dig)
                                    p_tgt_xor ^= u
                                    p_tgt_sum = (p_tgt_sum + u) & U64_MASK
                                    p_tgt_rolling.update(dig)
                                    if len(p_discrepancies) < max_discrepancies:
                                        p_discrepancies.append(
                                            {"type": "extra_in_target", "pk": jsonable([row[i] for i in pk_indices])}
                                        )
                            break

                        last_pk_raw = [src_rows[-1][i] for i in pk_indices]
                        last_pk_conv = [converters[i](src_rows[-1][i]) for i in pk_indices]
                        after_conv = (
                            [converters[i](v) for i, v in zip(pk_indices, cursor)]
                            if cursor is not None
                            else None
                        )

                        # Overlap Spanner range fetch with Python SHA-256 hashing of source rows
                        f_tgt = tgt_pool.submit(
                            retry_call,
                            lambda: target.fetch_range(
                                table,
                                col_names,
                                pk_cols,
                                pk_types,
                                after=after_conv,
                                until=last_pk_conv,
                                lower=p_lo,
                                upper=p_hi,
                            ),
                            max_retries=4,
                            base_delay=1.0,
                        )

                        src_map: dict[tuple[str, ...], tuple[bytes, list[str]]] = {}
                        c_src_xor, c_src_sum = 0, 0
                        for raw in src_rows:
                            conv = [fn(v) for fn, v in zip(converters, raw)]
                            canon = [canonical(v, b) for v, b in zip(conv, col_bases)]
                            dig = row_digest(canon)
                            u = digest_to_u64(dig)
                            c_src_xor ^= u
                            c_src_sum = (c_src_sum + u) & U64_MASK
                            p_src_rolling.update(dig)
                            pk_key = tuple(canon[i] for i in pk_indices)
                            src_map[pk_key] = (dig, canon)

                        tgt_rows = f_tgt.result()

                        p_chunks_checked += 1
                        p_rows_hashed += len(src_rows)
                        if on_progress is not None:
                            with rows_lock:
                                shared_rows[0] += len(src_rows)
                                total_so_far = shared_rows[0]
                            on_progress(total_so_far)

                        tgt_map: dict[tuple[str, ...], tuple[bytes, list[str]]] = {}
                        c_tgt_xor, c_tgt_sum = 0, 0
                        for row in tgt_rows:
                            canon = [canonical(v, b) for v, b in zip(row, col_bases)]
                            dig = row_digest(canon)
                            u = digest_to_u64(dig)
                            c_tgt_xor ^= u
                            c_tgt_sum = (c_tgt_sum + u) & U64_MASK
                            p_tgt_rolling.update(dig)
                            pk_key = tuple(canon[i] for i in pk_indices)
                            tgt_map[pk_key] = (dig, canon)

                        p_src_xor ^= c_src_xor
                        p_tgt_xor ^= c_tgt_xor
                        p_src_sum = (p_src_sum + c_src_sum) & U64_MASK
                        p_tgt_sum = (p_tgt_sum + c_tgt_sum) & U64_MASK

                        if c_src_xor != c_tgt_xor or c_src_sum != c_tgt_sum or len(src_rows) != len(tgt_rows):
                            p_chunks_mismatched += 1
                            # Pinpoint exact row-level discrepancies without leaking raw row contents
                            for pk_key, (s_dig, s_canon) in src_map.items():
                                if pk_key not in tgt_map:
                                    p_disc_count += 1
                                    if len(p_discrepancies) < max_discrepancies:
                                        p_discrepancies.append({"type": "missing_in_target", "pk": list(pk_key)})
                                else:
                                    t_dig, t_canon = tgt_map[pk_key]
                                    if s_dig != t_dig:
                                        p_disc_count += 1
                                        if len(p_discrepancies) < max_discrepancies:
                                            diff_cols = [
                                                col_names[i]
                                                for i in range(len(col_names))
                                                if s_canon[i] != t_canon[i]
                                            ]
                                            p_discrepancies.append(
                                                {"type": "value_mismatch", "pk": list(pk_key), "columns": diff_cols}
                                            )
                            for pk_key in tgt_map:
                                if pk_key not in src_map:
                                    p_disc_count += 1
                                    if len(p_discrepancies) < max_discrepancies:
                                        p_discrepancies.append({"type": "extra_in_target", "pk": list(pk_key)})

                        cursor = last_pk_raw
            finally:
                if use_dedicated_source:
                    try:
                        part_src_box[0].close()
                    except Exception:  # noqa: BLE001
                        pass

            return {
                "part_idx": part_idx,
                "src_xor": p_src_xor,
                "tgt_xor": p_tgt_xor,
                "src_sum": p_src_sum,
                "tgt_sum": p_tgt_sum,
                "src_digest": p_src_rolling.digest(),
                "tgt_digest": p_tgt_rolling.digest(),
                "src_hex": p_src_rolling.hexdigest(),
                "tgt_hex": p_tgt_rolling.hexdigest(),
                "chunks_checked": p_chunks_checked,
                "chunks_mismatched": p_chunks_mismatched,
                "rows_hashed": p_rows_hashed,
                "discrepancy_count": p_disc_count,
                "discrepancies": p_discrepancies,
            }

        if len(bounds) == 1:
            pr = _scan_partition(0, None, None, use_dedicated_source=False)
            src_xor, tgt_xor = pr["src_xor"], pr["tgt_xor"]
            src_sum, tgt_sum = pr["src_sum"], pr["tgt_sum"]
            source_checksum = pr["src_hex"]
            target_checksum = pr["tgt_hex"]
            chunks_checked = pr["chunks_checked"]
            chunks_mismatched = pr["chunks_mismatched"]
            rows_hashed = pr["rows_hashed"]
            discrepancy_count = pr["discrepancy_count"]
            discrepancies = pr["discrepancies"][:max_discrepancies]
        else:
            with ThreadPoolExecutor(max_workers=len(bounds)) as pool:
                futures = [
                    pool.submit(_scan_partition, idx, p_lo, p_hi, True)
                    for idx, (p_lo, p_hi) in enumerate(bounds)
                ]
                part_results = [f.result() for f in futures]

            src_xor, tgt_xor = 0, 0
            src_sum, tgt_sum = 0, 0
            final_src = hashlib.sha256()
            final_tgt = hashlib.sha256()
            chunks_checked = 0
            chunks_mismatched = 0
            rows_hashed = 0
            discrepancy_count = 0
            discrepancies = []

            for pr in part_results:
                src_xor ^= pr["src_xor"]
                tgt_xor ^= pr["tgt_xor"]
                src_sum = (src_sum + pr["src_sum"]) & U64_MASK
                tgt_sum = (tgt_sum + pr["tgt_sum"]) & U64_MASK
                final_src.update(pr["src_digest"])
                final_tgt.update(pr["tgt_digest"])
                chunks_checked += pr["chunks_checked"]
                chunks_mismatched += pr["chunks_mismatched"]
                rows_hashed += pr["rows_hashed"]
                discrepancy_count += pr["discrepancy_count"]
                if len(discrepancies) < max_discrepancies:
                    discrepancies.extend(pr["discrepancies"][: max_discrepancies - len(discrepancies)])

            source_checksum = final_src.hexdigest()
            target_checksum = final_tgt.hexdigest()

        hashes_match = (
            src_xor == tgt_xor
            and src_sum == tgt_sum
            and source_checksum == target_checksum
            and discrepancy_count == 0
        )
        return {
            "passed": hashes_match,
            "rows_hashed": rows_hashed,
            "chunks_checked": chunks_checked,
            "chunks_mismatched": chunks_mismatched,
            "partitions_used": len(bounds),
            "source_checksum": source_checksum,
            "target_checksum": target_checksum,
            "xor_match": src_xor == tgt_xor,
            "sum64_match": src_sum == tgt_sum,
            "discrepancy_count": discrepancy_count,
            "discrepancies": discrepancies,
        }

    # ------------------------------------------------------------------ 5. Sample Rows
    def _validate_samples(
        self,
        table: str,
        mapping: dict[str, Any],
        source: SourceAdapter,
        target: TargetAdapter,
        sample_size: int,
    ) -> dict[str, Any]:
        if mapping.get("synthetic_pk"):
            return {"passed": True, "skipped": True, "reason": "Table uses synthetic PK"}

        cols = [c for c in mapping["columns"] if not c.get("is_generated")]
        col_names = [c["name"] for c in cols]
        col_bases = [c["target_base"] for c in cols]
        converters = [make_converter(c["conversion"], nullable=c["nullable"], column=f"{table}.{c['name']}") for c in cols]
        pk_cols = mapping["primary_key"]
        col_idx = {name: i for i, name in enumerate(col_names)}
        pk_indices = [col_idx[p] for p in pk_cols]
        int_pk = len(pk_cols) == 1 and cols[pk_indices[0]]["target_base"] == "INT64"

        keys = source.sample_keys(table, pk_cols, sample_size, int_pk=int_pk)
        if not keys:
            return {"passed": True, "samples_checked": 0, "mismatches": []}

        conv_keys = [[converters[i](k[pos]) for pos, i in enumerate(pk_indices)] for k in keys]
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_src = pool.submit(source.fetch_by_keys, table, col_names, pk_cols, keys)
            f_tgt = pool.submit(target.read_keys, table, col_names, conv_keys)
            src_rows = f_src.result()
            tgt_rows = f_tgt.result()

        src_map: dict[tuple[str, ...], list[str]] = {}
        for raw in src_rows:
            conv = [fn(v) for fn, v in zip(converters, raw)]
            canon = [canonical(v, b) for v, b in zip(conv, col_bases)]
            src_map[tuple(canon[i] for i in pk_indices)] = canon

        tgt_map: dict[tuple[str, ...], list[str]] = {}
        for row in tgt_rows:
            canon = [canonical(v, b) for v, b in zip(row, col_bases)]
            tgt_map[tuple(canon[i] for i in pk_indices)] = canon

        mismatches: list[dict[str, Any]] = []
        for pk_key, s_canon in src_map.items():
            t_canon = tgt_map.get(pk_key)
            if t_canon is None:
                mismatches.append({"pk": list(pk_key), "type": "missing_in_target"})
            elif s_canon != t_canon:
                diff_cols = [col_names[i] for i in range(len(col_names)) if s_canon[i] != t_canon[i]]
                mismatches.append({"pk": list(pk_key), "type": "value_mismatch", "columns": diff_cols})

        return {
            "passed": len(mismatches) == 0,
            "samples_checked": len(src_map),
            "mismatches": mismatches,
        }

    # ------------------------------------------------------------------ 6. Foreign Key Orphan Checks
    def _validate_fk_orphans(self, table: str, mapping: dict[str, Any], target: TargetAdapter) -> dict[str, Any]:
        fks = mapping.get("foreign_keys", [])
        results: list[dict[str, Any]] = []
        total_orphans = 0
        for fk in fks:
            cnt = target.orphan_count(table, fk["columns"], fk["ref_table"], fk["ref_columns"])
            total_orphans += cnt
            results.append(
                {
                    "constraint": fk["name"],
                    "columns": fk["columns"],
                    "ref_table": fk["ref_table"],
                    "ref_columns": fk["ref_columns"],
                    "orphan_count": cnt,
                    "passed": cnt == 0,
                }
            )
        return {"passed": total_orphans == 0, "total_orphans": total_orphans, "foreign_keys": results}
