"""Validation Agent: schema, row counts, aggregates (SUM/MIN/MAX/COUNT), chunked hashes, samples, FK orphans."""
from __future__ import annotations

import hashlib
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
        if base in NUMERIC_BASES:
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
        checks: list[str] | None = None,
        tables_filter: list[str] | None = None,
        sample_size: int | None = None,
        hash_chunk_size: int | None = None,
        job_id: str | None = None,
    ) -> dict[str, Any]:
        cfg = get_settings()
        enabled = set(checks or ["schema", "counts", "aggregates", "hashes", "samples", "fk_orphans"])
        sample_size = sample_size or cfg.validation_sample_size
        hash_chunk_size = hash_chunk_size or cfg.validation_hash_chunk_size
        max_disc = cfg.validation_max_reported_discrepancies
        tol = cfg.validation_float_rel_tolerance

        table_mappings: dict[str, dict[str, Any]] = ddl_artifact.get("table_mappings", {})
        filter_set = {t.lower() for t in tables_filter} if tables_filter else None
        selected = [t for t in table_mappings if filter_set is None or t.lower() in filter_set]

        started = time.monotonic()
        log_event(
            migration_id, "INFO", "validator",
            f"Validation starting ({sorted(enabled)}) across {len(selected)} tables",
            job_id=job_id,
        )

        # 1. Schema validation
        schema_res = self._validate_schema(ddl_artifact, target, selected) if "schema" in enabled else None

        # 2. Per-table validations
        table_results: list[dict[str, Any]] = []
        total_discrepancies = 0

        for tname in selected:
            mapping = table_mappings[tname]
            t_res: dict[str, Any] = {"table": tname, "passed": True, "checks": {}}

            if "counts" in enabled:
                c_res = self._validate_counts(tname, source, target)
                t_res["checks"]["counts"] = c_res
                if not c_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += abs(c_res["diff"])

            if "aggregates" in enabled:
                a_res = self._validate_aggregates(tname, mapping, source, target, tol)
                t_res["checks"]["aggregates"] = a_res
                if not a_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += len(a_res["mismatches"])

            if "hashes" in enabled:
                h_res = self._validate_hashes(tname, mapping, source, target, hash_chunk_size, max_disc)
                t_res["checks"]["hashes"] = h_res
                if not h_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += h_res["discrepancy_count"]

            if "samples" in enabled:
                s_res = self._validate_samples(tname, mapping, source, target, sample_size)
                t_res["checks"]["samples"] = s_res
                if not s_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += len(s_res["mismatches"])

            if "fk_orphans" in enabled:
                fk_res = self._validate_fk_orphans(tname, mapping, target)
                t_res["checks"]["fk_orphans"] = fk_res
                if not fk_res["passed"]:
                    t_res["passed"] = False
                    total_discrepancies += fk_res["total_orphans"]

            table_results.append(t_res)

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
        src_count = source.count(table)
        tgt_count = target.count(table)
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

        src_aggs = source.aggregates(table, specs)
        tgt_aggs = target.aggregates(table, specs, col_types)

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
        for c in cols:
            if c.get("data_type") == "enum":
                sg = {str(k): v for k, v in source.group_counts(table, c["name"]).items()}
                tg = {str(k): v for k, v in target.group_counts(table, c["name"]).items()}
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

        src_xor, tgt_xor = 0, 0
        src_sum, tgt_sum = 0, 0
        src_rolling = hashlib.sha256()
        tgt_rolling = hashlib.sha256()

        chunks_checked = 0
        chunks_mismatched = 0
        rows_hashed = 0
        discrepancy_count = 0
        discrepancies: list[dict[str, Any]] = []

        cursor: list[Any] | None = None
        while True:
            src_rows = source.fetch_chunk(
                table, col_names, pk_cols, after=cursor, limit=chunk_size, binary_order=True, string_pk=string_pk,
            )
            if not src_rows:
                # Check if target has trailing extra rows after last cursor
                tail_tgt = target.fetch_range(table, col_names, pk_cols, pk_types, after=cursor)
                if tail_tgt:
                    chunks_mismatched += 1
                    discrepancy_count += len(tail_tgt)
                    for r in tail_tgt[: max(0, max_discrepancies - len(discrepancies))]:
                        discrepancies.append({"type": "extra_in_target", "pk": jsonable([r[i] for i in pk_indices])})
                break

            last_pk_raw = [src_rows[-1][i] for i in pk_indices]
            last_pk_conv = [converters[i](src_rows[-1][i]) for i in pk_indices]
            after_conv = [converters[i](v) for i, v in zip(pk_indices, cursor)] if cursor is not None else None

            tgt_rows = target.fetch_range(
                table, col_names, pk_cols, pk_types, after=after_conv, until=last_pk_conv,
            )

            chunks_checked += 1
            rows_hashed += len(src_rows)

            src_map: dict[tuple[str, ...], tuple[bytes, list[str]]] = {}
            c_src_xor, c_src_sum = 0, 0
            for raw in src_rows:
                conv = [fn(v) for fn, v in zip(converters, raw)]
                canon = [canonical(v, b) for v, b in zip(conv, col_bases)]
                dig = row_digest(canon)
                u = digest_to_u64(dig)
                c_src_xor ^= u
                c_src_sum = (c_src_sum + u) & U64_MASK
                src_rolling.update(dig)
                pk_key = tuple(canon[i] for i in pk_indices)
                src_map[pk_key] = (dig, canon)

            tgt_map: dict[tuple[str, ...], tuple[bytes, list[str]]] = {}
            c_tgt_xor, c_tgt_sum = 0, 0
            for row in tgt_rows:
                canon = [canonical(v, b) for v, b in zip(row, col_bases)]
                dig = row_digest(canon)
                u = digest_to_u64(dig)
                c_tgt_xor ^= u
                c_tgt_sum = (c_tgt_sum + u) & U64_MASK
                tgt_rolling.update(dig)
                pk_key = tuple(canon[i] for i in pk_indices)
                tgt_map[pk_key] = (dig, canon)

            src_xor ^= c_src_xor
            tgt_xor ^= c_tgt_xor
            src_sum = (src_sum + c_src_sum) & U64_MASK
            tgt_sum = (tgt_sum + c_tgt_sum) & U64_MASK

            if c_src_xor != c_tgt_xor or c_src_sum != c_tgt_sum or len(src_rows) != len(tgt_rows):
                chunks_mismatched += 1
                # Pinpoint exact row-level discrepancies without leaking raw row contents
                for pk_key, (s_dig, s_canon) in src_map.items():
                    if pk_key not in tgt_map:
                        discrepancy_count += 1
                        if len(discrepancies) < max_discrepancies:
                            discrepancies.append({"type": "missing_in_target", "pk": list(pk_key)})
                    else:
                        t_dig, t_canon = tgt_map[pk_key]
                        if s_dig != t_dig:
                            discrepancy_count += 1
                            if len(discrepancies) < max_discrepancies:
                                diff_cols = [
                                    col_names[i] for i in range(len(col_names)) if s_canon[i] != t_canon[i]
                                ]
                                discrepancies.append(
                                    {"type": "value_mismatch", "pk": list(pk_key), "columns": diff_cols}
                                )
                for pk_key in tgt_map:
                    if pk_key not in src_map:
                        discrepancy_count += 1
                        if len(discrepancies) < max_discrepancies:
                            discrepancies.append({"type": "extra_in_target", "pk": list(pk_key)})

            cursor = last_pk_raw

        hashes_match = (
            src_xor == tgt_xor
            and src_sum == tgt_sum
            and src_rolling.hexdigest() == tgt_rolling.hexdigest()
            and discrepancy_count == 0
        )
        return {
            "passed": hashes_match,
            "rows_hashed": rows_hashed,
            "chunks_checked": chunks_checked,
            "chunks_mismatched": chunks_mismatched,
            "source_checksum": src_rolling.hexdigest(),
            "target_checksum": tgt_rolling.hexdigest(),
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

        src_rows = source.fetch_by_keys(table, col_names, pk_cols, keys)
        conv_keys = [[converters[i](k[pos]) for pos, i in enumerate(pk_indices)] for k in keys]
        tgt_rows = target.read_keys(table, col_names, conv_keys)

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
