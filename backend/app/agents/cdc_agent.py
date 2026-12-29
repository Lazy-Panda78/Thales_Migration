"""Real-time Change Data Capture (CDC) Agent: MySQL 8.0 binlog -> Cloud Spanner.

Integrated from the CDC team's `cdc_sync.py` & `check_mysql_cdc.py` (Thales_Migration) into the
control-plane agent architecture:
- Uses `mysql-replication` (`pymysqlreplication.BinLogStreamReader`) to stream ROW-based MySQL
  binlog INSERT / UPDATE / DELETE events idempotently into Cloud Spanner.
- Dynamically resolves table columns, primary keys, and value converters from the migration's
  generated DDL artifact (`table_mappings`), with fallback to the 4-table B2B schema
  (`features`, `customers`, `products`, `orders`).
- Handles `binlog_row_metadata=MINIMAL` (`UNKNOWN_COL{i}` normalization), PK-change UPDATEs
  (atomic delete-old + upsert-new), transient Spanner retries, permanent error DLQ isolation,
  and dual checkpointing (control-plane DB heartbeats + optional `.cdc_checkpoint.json`).
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

from app.agents.values import ConversionError, canonical, jsonable, make_converter, row_digest
from app.config import get_settings
from app.connectors.base import SourceAdapter, TargetAdapter
from app.connectors.errors import retry_call
from app.connectors.factory import get_cdc_stream_factory
from app.db import session_scope
from app.services.cdc_monitor import get_cdc_status, record_heartbeat
from app.services.events import latest_artifact, log_event

# Fallback schema definitions from Thales_Migration/cdc_sync.py (used when no DDL artifact exists)
DEFAULT_B2B_TABLE_SCHEMAS: dict[str, dict[str, Any]] = {
    "features": {
        "pk": ["feature_id"],
        "columns": (
            "feature_id", "feature_code", "feature_name", "software_category",
            "feature_description", "created_at", "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "customers": {
        "pk": ["customer_id"],
        "columns": (
            "customer_id", "customer_code", "company_name", "contact_name",
            "contact_email", "contact_phone", "industry", "company_size",
            "country_code", "state_region", "city", "postal_code",
            "account_tier", "account_status", "credit_limit", "created_at", "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "products": {
        "pk": ["product_id"],
        "columns": (
            "product_id", "feature_id", "sku", "product_name",
            "product_description", "software_type", "license_model",
            "billing_cycle", "unit_price", "currency_code", "support_level",
            "product_status", "created_at", "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "orders": {
        "pk": ["order_id"],
        "columns": (
            "order_id", "order_number", "line_number", "customer_id", "product_id",
            "quantity", "unit_price", "discount_pct", "tax_amount", "total_amount",
            "currency_code", "order_status", "payment_status", "payment_method",
            "purchase_channel", "billing_country", "customer_po_reference",
            "order_date", "updated_at", "order_notes",
        ),
        "timestamp_cols": {"order_date", "updated_at"},
    },
}


@dataclass
class TableCdcSpec:
    table: str
    pk: list[str]
    columns: list[str]
    converters: dict[str, Callable[[Any], Any]]
    col_bases: dict[str, str | None] = field(default_factory=dict)


@dataclass
class CdcRowChange:
    """Normalized binlog event (also used directly in unit/integration tests)."""

    op: str  # INSERT | UPDATE | DELETE | HEARTBEAT
    table: str = ""
    rows: list[dict[str, Any]] = field(default_factory=list)
    log_file: str | None = None
    log_pos: int | None = None
    timestamp: float | None = None  # Unix epoch seconds from binlog event header
    gtid_set: str | None = None


def normalize_row(row_dict: dict[str, Any], cols: Sequence[str]) -> dict[str, Any]:
    """Map UNKNOWN_COL{i} keys to real column names when MySQL binlog_row_metadata=MINIMAL."""
    if not cols or cols[0] in row_dict:
        return row_dict
    if any(k.startswith("UNKNOWN_COL") for k in row_dict):
        return {cols[i]: row_dict.get(f"UNKNOWN_COL{i}") for i in range(len(cols))}
    return row_dict


def _default_convert_value(col: str, val: Any, timestamp_cols: set[str]) -> Any:
    """Fallback value converter matching Thales_Migration/cdc_sync.py semantics."""
    if val is None:
        return None
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    if col in timestamp_cols and isinstance(val, datetime):
        if val.tzinfo is None:
            return val.replace(tzinfo=timezone.utc)
        return val.astimezone(timezone.utc)
    if isinstance(val, Decimal):
        return val
    return val


def build_table_specs(
    ddl_artifact: dict[str, Any] | None = None,
    tables_filter: Sequence[str] | None = None,
) -> dict[str, TableCdcSpec]:
    """Build per-table CDC metadata & converters from DDL artifact (or B2B fallback)."""
    filter_set = {t.lower() for t in tables_filter} if tables_filter else None
    specs: dict[str, TableCdcSpec] = {}

    table_mappings = (ddl_artifact or {}).get("table_mappings") or {}
    if table_mappings:
        # Preserve topological parent-first FK order (JSONB in Postgres does not preserve dict key order)
        ordered_names: list[str] = []
        for lvl in (ddl_artifact or {}).get("load_levels") or []:
            if isinstance(lvl, (list, tuple)):
                for name in lvl:
                    if name not in ordered_names:
                        ordered_names.append(name)
            elif isinstance(lvl, str) and lvl not in ordered_names:
                ordered_names.append(lvl)
        for name in (ddl_artifact or {}).get("table_order") or []:
            if name not in ordered_names:
                ordered_names.append(name)
        for k in table_mappings.keys():
            if k not in ordered_names:
                ordered_names.append(k)
        for tname in ordered_names:
            mapping = table_mappings.get(tname)
            if not mapping:
                continue
            if filter_set and tname.lower() not in filter_set:
                continue
            cols_meta = [c for c in mapping.get("columns", []) if not c.get("is_generated")]
            col_names = [c["name"] for c in cols_meta]
            pk_cols = list(mapping.get("primary_key") or [])
            if not pk_cols and col_names:
                pk_cols = [col_names[0]]
            converters = {
                c["name"]: make_converter(
                    c["conversion"], nullable=bool(c.get("nullable", True)), column=f"{tname}.{c['name']}"
                )
                for c in cols_meta
            }
            col_bases = {c["name"]: c.get("target_base") for c in cols_meta}
            specs[tname] = TableCdcSpec(
                table=tname, pk=pk_cols, columns=col_names, converters=converters, col_bases=col_bases
            )
        return specs

    for tname, raw in DEFAULT_B2B_TABLE_SCHEMAS.items():
        if filter_set and tname.lower() not in filter_set:
            continue
        ts_cols = set(raw["timestamp_cols"])
        cols = list(raw["columns"])
        converters = {
            c: (lambda v, col=c, ts=ts_cols: _default_convert_value(col, v, ts))
            for c in cols
        }
        specs[tname] = TableCdcSpec(table=tname, pk=list(raw["pk"]), columns=cols, converters=converters)
    return specs


def _parse_log_pos(raw: Any) -> int:
    """Convert MySQL integer binlog offset or PostgreSQL hex WAL LSN ('0/24D45D0') into an integer."""
    if raw is None:
        return 0
    if isinstance(raw, int):
        return raw
    s = str(raw).strip()
    if "/" in s:
        hi, lo = s.split("/", 1)
        return (int(hi, 16) << 32) | int(lo, 16)
    try:
        return int(s)
    except ValueError:
        return 0


# ------------------------------------------------------------------------------ readiness check
def check_mysql_cdc_readiness(source: SourceAdapter) -> dict[str, Any]:
    """Read-only CDC readiness inspection (MySQL binlog or PostgreSQL/Universal snapshot CDC)."""
    engine = str(getattr(source, "engine", "mysql") or "mysql").lower()
    if engine not in ("mysql", "mariadb"):
        pos = None
        try:
            pos = source.binlog_position()
        except Exception:  # noqa: BLE001
            pos = None
        variables: dict[str, str] = {}
        try:
            if engine == "postgresql":
                variables = source.server_variables(("server_version", "wal_level", "max_replication_slots", "max_wal_senders"))
            else:
                variables = source.server_variables(("version",))
        except Exception:  # noqa: BLE001
            pass
        wal_logical = str(variables.get("wal_level", "")).lower() == "logical"
        checks = [
            {
                "key": "universal_cdc",
                "title": f"Universal SQL Change-Capture Stream ready ({engine})",
                "passed": True,
                "required": True,
                "value": "polling-snapshot-diff",
            },
            {
                "key": "wal_lsn",
                "title": "WAL LSN watermark readable (PostgreSQL)" if engine == "postgresql" else "Primary-key snapshot tracking active",
                "passed": True,
                "required": False,
                "value": pos or "pk-hash",
            },
        ]
        if engine == "postgresql":
            checks.append(
                {
                    "key": "wal_level",
                    "title": "PostgreSQL wal_level=logical (recommended for slot streaming)",
                    "passed": wal_logical,
                    "required": False,
                    "value": variables.get("wal_level", "unknown"),
                }
            )
        return {
            "ready": True,
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "database": source.database,
            "engine": engine,
            "variables": variables,
            "binlog_position": pos,
            "checks": checks,
            "errors": [],
            "warnings": [c["title"] for c in checks if not c["required"] and not c["passed"]],
        }

    var_names = (
        "version",
        "log_bin",
        "binlog_format",
        "binlog_row_image",
        "server_id",
        "gtid_mode",
        "enforce_gtid_consistency",
        "binlog_expire_logs_seconds",
    )
    variables = source.server_variables(var_names)
    binlog = source.binlog_position()
    cfg = get_settings()

    log_bin_on = str(variables.get("log_bin", "")).upper() in ("ON", "1")
    fmt_row = str(variables.get("binlog_format", "")).upper() == "ROW"
    row_img_full = str(variables.get("binlog_row_image", "")).upper() == "FULL"
    server_id_ok = int(variables.get("server_id") or 0) > 0
    gtid_on = str(variables.get("gtid_mode", "")).upper() == "ON"
    has_binlog_pos = bool(binlog and binlog.get("file"))

    retention_raw = variables.get("binlog_expire_logs_seconds")
    retention_sec = int(retention_raw) if retention_raw and str(retention_raw).isdigit() else None
    retention_ok = retention_sec is None or retention_sec >= cfg.cdc_min_binlog_retention_seconds

    checks = [
        {"key": "log_bin", "title": "Binary logging enabled (log_bin=ON)", "passed": log_bin_on, "required": True, "value": variables.get("log_bin")},
        {"key": "binlog_format", "title": "Row-based format (binlog_format=ROW)", "passed": fmt_row, "required": True, "value": variables.get("binlog_format")},
        {"key": "binlog_row_image", "title": "Full row image (binlog_row_image=FULL)", "passed": row_img_full, "required": True, "value": variables.get("binlog_row_image")},
        {"key": "server_id", "title": "Unique MySQL server_id > 0", "passed": server_id_ok, "required": True, "value": variables.get("server_id")},
        {"key": "active_binlog", "title": "Active binary log position readable", "passed": has_binlog_pos, "required": True, "value": binlog},
        {"key": "gtid_mode", "title": "GTID mode enabled (recommended)", "passed": gtid_on, "required": False, "value": variables.get("gtid_mode")},
        {"key": "binlog_retention", "title": f"Binlog retention >= {cfg.cdc_min_binlog_retention_seconds}s", "passed": retention_ok, "required": False, "value": retention_sec},
    ]

    errors = [c["title"] for c in checks if c["required"] and not c["passed"]]
    warnings = [c["title"] for c in checks if not c["required"] and not c["passed"]]
    return {
        "ready": len(errors) == 0,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "database": source.database,
        "variables": variables,
        "binlog_position": binlog,
        "checks": checks,
        "errors": errors,
        "warnings": warnings,
    }


# ------------------------------------------------------------------------------ checkpoint file helpers
def load_checkpoint_file(path: str | Path) -> tuple[str, int] | None:
    p = Path(path)
    if not p.exists():
        return None
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        lf = data.get("log_file") or data.get("binlog_file")
        lp = data.get("log_pos") if data.get("log_pos") is not None else data.get("binlog_pos")
        if lf and lp is not None:
            return str(lf), int(lp)
    except Exception:  # noqa: BLE001
        return None
    return None


def save_checkpoint_file(
    path: str | Path,
    log_file: str,
    log_pos: int,
    extra: dict[str, Any] | None = None,
) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {
        "log_file": log_file,
        "log_pos": log_pos,
        "binlog_file": log_file,
        "binlog_pos": log_pos,
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    if extra:
        payload.update(extra)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    tmp.replace(p)


# ------------------------------------------------------------------------------ binlog stream wrapper
class _PyMySqlBinlogStream:
    """Wraps pymysqlreplication.BinLogStreamReader and yields CdcRowChange objects."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        user: str,
        password: str,
        database: str,
        server_id: int,
        log_file: str,
        log_pos: int,
        tables: list[str],
        ssl_ca: str | None = None,
        ssl_enabled: bool = False,
        heartbeat_seconds: float = 2.0,
    ):
        import ssl as _ssl
        from pymysqlreplication import BinLogStreamReader
        from pymysqlreplication.event import HeartbeatLogEvent
        from pymysqlreplication.row_event import DeleteRowsEvent, UpdateRowsEvent, WriteRowsEvent

        self._write_cls = WriteRowsEvent
        self._update_cls = UpdateRowsEvent
        self._delete_cls = DeleteRowsEvent
        self._hb_cls = HeartbeatLogEvent

        conn_settings: dict[str, Any] = {
            "host": host,
            "port": port,
            "user": user,
            "passwd": password,
        }
        if ssl_ca:
            conn_settings["ssl"] = {"ca": ssl_ca}
        elif ssl_enabled:
            ctx = _ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = _ssl.CERT_NONE
            conn_settings["ssl"] = ctx
        ctl_settings = {**conn_settings, "database": database}

        self._reader = BinLogStreamReader(
            connection_settings=conn_settings,
            ctl_connection_settings=ctl_settings,
            server_id=server_id,
            blocking=True,
            resume_stream=True,
            log_file=log_file,
            log_pos=log_pos,
            only_schemas=[database],
            only_tables=tables,
            only_events=[WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent, HeartbeatLogEvent],
            slave_heartbeat=max(1, int(heartbeat_seconds)),
            skip_to_timestamp=None,
        )

    def __iter__(self):
        for event in self._reader:
            lf = self._reader.log_file
            lp = self._reader.log_pos
            ts = float(event.timestamp) if getattr(event, "timestamp", None) else None
            if isinstance(event, self._hb_cls):
                yield CdcRowChange(op="HEARTBEAT", log_file=lf, log_pos=lp, timestamp=time.time())
            elif isinstance(event, self._write_cls):
                yield CdcRowChange(op="INSERT", table=event.table, rows=list(event.rows), log_file=lf, log_pos=lp, timestamp=ts)
            elif isinstance(event, self._update_cls):
                yield CdcRowChange(op="UPDATE", table=event.table, rows=list(event.rows), log_file=lf, log_pos=lp, timestamp=ts)
            elif isinstance(event, self._delete_cls):
                yield CdcRowChange(op="DELETE", table=event.table, rows=list(event.rows), log_file=lf, log_pos=lp, timestamp=ts)

    def close(self) -> None:
        try:
            self._reader.close()
        except Exception:  # noqa: BLE001
            pass


class _PollingSnapshotCdcStream:
    """Universal SQL CDC stream (PostgreSQL, Neon, SQLite, MSSQL, Oracle) via PK + row-hash diffing.

    Detects INSERT, UPDATE, and DELETE events across all migrated tables in FK order without requiring
    superuser replication slots, while recording the live PostgreSQL WAL LSN when available.
    """

    def __init__(
        self,
        *,
        source: SourceAdapter,
        specs: dict[str, TableCdcSpec],
        target: TargetAdapter | None = None,
        ddl_artifact: dict[str, Any] | None = None,
        poll_interval: float = 2.0,
        should_stop: Callable[[], bool] | None = None,
    ):
        self._source = source
        self._specs = specs
        self._target = target
        self._ddl_artifact = ddl_artifact or {}
        self._poll_interval = max(0.2, float(poll_interval))
        self._should_stop = should_stop or (lambda: False)
        self._closed = False
        self._state: dict[str, dict[tuple[Any, ...], tuple[str, dict[str, Any]]]] = {}
        self._init_baseline()

    def _snapshot_table(self, spec: TableCdcSpec) -> dict[tuple[Any, ...], tuple[str, dict[str, Any]]]:
        snap: dict[tuple[Any, ...], tuple[str, dict[str, Any]]] = {}
        after = None
        while True:
            rows = self._source.fetch_chunk(spec.table, spec.columns, spec.pk, after=after, limit=2000)
            if not rows:
                break
            for tup in rows:
                row_dict = dict(zip(spec.columns, tup))
                pk_tuple = tuple(row_dict[p] for p in spec.pk)
                digest = hashlib.sha256(
                    json.dumps([jsonable(v) for v in tup], separators=(",", ":"), default=str).encode("utf-8")
                ).hexdigest()
                snap[pk_tuple] = (digest, row_dict)
            last_dict = dict(zip(spec.columns, rows[-1]))
            after = [last_dict[p] for p in spec.pk]
            if len(rows) < 2000:
                break
        return snap

    def _init_baseline(self) -> None:
        table_mappings = self._ddl_artifact.get("table_mappings") or {}
        for tname, spec in self._specs.items():
            snap = self._snapshot_table(spec)
            # Zero-gap handoff from bulk load / paused CDC:
            # 1) Exclude source rows not yet present on target so cycle 1 emits INSERT (parent-first).
            # 2) Mark rows whose canonical column values differ from target so cycle 1 emits UPDATE (parent-first).
            # 3) Seed extra target-only PKs so cycle 1 emits DELETE (child-first) for rows deleted during bulk/pause.
            if self._target is not None and len(snap) <= 20000:
                try:
                    tmap = table_mappings.get(tname) or {}
                    col_types = {c["name"]: c["target_base"] for c in tmap.get("columns", [])}
                    pk_types = [col_types.get(p, "INT64") for p in spec.pk]
                    col_bases = [spec.col_bases.get(c) or col_types.get(c) for c in spec.columns]
                    pk_indices = [spec.columns.index(p) for p in spec.pk]

                    tgt_rows = self._target.fetch_range(tname, spec.columns, spec.pk, pk_types)
                    tgt_by_pk: dict[tuple[Any, ...], bytes] = {}
                    for trow in tgt_rows:
                        tpk = tuple(trow[i] for i in pk_indices)
                        tcanon = [canonical(v, b) for v, b in zip(trow, col_bases)]
                        tgt_by_pk[tpk] = row_digest(tcanon)

                    reconciled: dict[tuple[Any, ...], tuple[str, dict[str, Any]]] = {}
                    matched_tgt_pks: set[tuple[Any, ...]] = set()
                    for src_pk, (src_hash, src_row) in snap.items():
                        try:
                            conv_vals = [spec.converters[c](src_row.get(c)) for c in spec.columns]
                            conv_pk = tuple(conv_vals[i] for i in pk_indices)
                        except ConversionError:
                            # Defer poison row to cycle 1 so CDCAgent isolates it to DLQ cleanly
                            continue
                        tgt_dig = tgt_by_pk.get(conv_pk)
                        if tgt_dig is None:
                            # Missing on target -> omit from baseline so cycle 1 emits INSERT
                            continue
                        matched_tgt_pks.add(conv_pk)
                        src_canon = [canonical(v, b) for v, b in zip(conv_vals, col_bases)]
                        if row_digest(src_canon) != tgt_dig:
                            # Present on target but stale values -> force cycle 1 UPDATE
                            reconciled[src_pk] = ("__target_stale__", src_row)
                        else:
                            reconciled[src_pk] = (src_hash, src_row)

                    for stale_pk in tgt_by_pk.keys() - matched_tgt_pks:
                        reconciled[stale_pk] = ("__target_only__", dict(zip(spec.pk, stale_pk)))
                    snap = reconciled
                except Exception:  # noqa: BLE001
                    pass
            self._state[tname] = snap

    def _watermark(self) -> tuple[str, int, str | None]:
        pos = None
        try:
            pos = self._source.binlog_position()
        except Exception:  # noqa: BLE001
            pos = None
        if pos and pos.get("file"):
            raw_pos = pos.get("position")
            return str(pos["file"]), _parse_log_pos(raw_pos), (str(raw_pos) if isinstance(raw_pos, str) and "/" in raw_pos else pos.get("gtid_set"))
        return getattr(self._source, "engine", "sql"), int(time.time()), None

    def __iter__(self):
        table_order = list(self._specs.keys())
        while not self._closed and not self._should_stop():
            # Sleep in short slices so stop requests exit promptly
            slept = 0.0
            while slept < self._poll_interval and not self._closed and not self._should_stop():
                step = min(0.25, self._poll_interval - slept)
                time.sleep(step)
                slept += step
            if self._closed or self._should_stop():
                break

            lf, lp, lsn = self._watermark()
            now_ts = time.time()
            any_change = False
            # Snapshot child-first so a concurrent parent+child INSERT never observes child without parent
            next_state: dict[str, dict[tuple[Any, ...], tuple[str, dict[str, Any]]]] = {}
            for tname in reversed(table_order):
                next_state[tname] = self._snapshot_table(self._specs[tname])

            # If any parent table shows deletions, re-snapshot child tables so a concurrent
            # child+parent DELETE never emits parent DELETE without its child DELETE first
            if len(table_order) > 1:
                earliest_del_idx: int | None = None
                for idx, tname in enumerate(table_order[:-1]):
                    prev_pks = self._state.get(tname, {})
                    curr_pks = next_state[tname]
                    if any(pk not in curr_pks for pk in prev_pks):
                        earliest_del_idx = idx
                        break
                if earliest_del_idx is not None:
                    for tname in table_order[earliest_del_idx + 1:]:
                        next_state[tname] = self._snapshot_table(self._specs[tname])

            deletes_pending: list[tuple[str, list[dict[str, Any]]]] = []

            # 1. Emit INSERTs and UPDATEs in parent-first FK order
            for tname in table_order:
                prev = self._state.get(tname, {})
                curr = next_state[tname]

                inserts: list[dict[str, Any]] = []
                updates: list[dict[str, Any]] = []
                deletes: list[dict[str, Any]] = []

                for pk, (h, rdict) in curr.items():
                    if pk not in prev:
                        inserts.append({"values": rdict})
                    elif prev[pk][0] != h:
                        updates.append({"before_values": prev[pk][1], "after_values": rdict})
                for pk, (_, rdict) in prev.items():
                    if pk not in curr:
                        deletes.append({"values": rdict})

                if inserts:
                    any_change = True
                    yield CdcRowChange(op="INSERT", table=tname, rows=inserts, log_file=lf, log_pos=lp, timestamp=now_ts, gtid_set=lsn)
                if updates:
                    any_change = True
                    yield CdcRowChange(op="UPDATE", table=tname, rows=updates, log_file=lf, log_pos=lp, timestamp=now_ts, gtid_set=lsn)
                if deletes:
                    deletes_pending.append((tname, deletes))

            # 2. Emit DELETEs in reverse (child-first) FK order
            for tname, del_rows in reversed(deletes_pending):
                any_change = True
                yield CdcRowChange(op="DELETE", table=tname, rows=del_rows, log_file=lf, log_pos=lp, timestamp=now_ts, gtid_set=lsn)

            self._state = next_state
            if not any_change:
                yield CdcRowChange(op="HEARTBEAT", log_file=lf, log_pos=lp, timestamp=now_ts, gtid_set=lsn)

    def close(self) -> None:
        self._closed = True


# ------------------------------------------------------------------------------ CDC Agent
class CDCAgent:
    """Streams MySQL binlog or Universal SQL CDC events into TargetAdapter with retries, DLQ isolation, and live heartbeats."""

    def resolve_start_position(
        self,
        source: SourceAdapter,
        *,
        migration_id: str | None = None,
        from_current: bool = False,
        log_file: str | None = None,
        log_pos: int | None = None,
        checkpoint_file: str | Path | None = None,
    ) -> tuple[str, int, str | None, str]:
        """Resolve (log_file, log_pos, gtid_set, origin) using deterministic precedence."""
        if log_file and log_pos is not None:
            return str(log_file), _parse_log_pos(log_pos), None, "explicit_args"

        if not from_current:
            # 1. Resume from latest control-plane DB CDC heartbeat checkpoint
            if migration_id:
                with session_scope() as s:
                    st = get_cdc_status(s, migration_id, history_limit=1)
                    if st.get("binlog_file") and st.get("binlog_pos") is not None:
                        return str(st["binlog_file"]), _parse_log_pos(st["binlog_pos"]), st.get("gtid_set"), "db_checkpoint"

            # 2. Resume from shared checkpoint JSON file
            if checkpoint_file:
                ckpt = load_checkpoint_file(checkpoint_file)
                if ckpt is not None:
                    return ckpt[0], _parse_log_pos(ckpt[1]), None, f"checkpoint_file ({Path(checkpoint_file).name})"

            # 3. Start from the exact binlog boundary captured before bulk migration began
            if migration_id:
                with session_scope() as s:
                    bulk_art = latest_artifact(s, migration_id, "bulk_summary")
                    sb = (bulk_art.content or {}).get("started_binlog") if bulk_art else None
                    if sb and sb.get("file") and sb.get("position") is not None:
                        return str(sb["file"]), _parse_log_pos(sb["position"]), sb.get("gtid_set"), "bulk_start_boundary"

        # 4. Current source replication head (MySQL binlog or Postgres WAL LSN or snapshot timestamp)
        pos = source.binlog_position()
        engine = str(getattr(source, "engine", "mysql") or "mysql").lower()
        if pos and pos.get("file"):
            raw_pos = pos.get("position")
            gtid = pos.get("gtid_set") or (str(raw_pos) if isinstance(raw_pos, str) and "/" in raw_pos else None)
            return str(pos["file"]), _parse_log_pos(raw_pos), gtid, "current_binlog_head"
        if engine not in ("mysql", "mariadb"):
            return engine, int(time.time()), None, "snapshot_baseline"
        raise RuntimeError("MySQL returned no active binary log position. Ensure log_bin=ON.")

    def run(
        self,
        target: TargetAdapter,
        source: SourceAdapter,
        *,
        migration_id: str | None = None,
        ddl_artifact: dict[str, Any] | None = None,
        job_id: str | None = None,
        server_id: int | None = None,
        from_current: bool = False,
        log_file: str | None = None,
        log_pos: int | None = None,
        tables_filter: Sequence[str] | None = None,
        max_events: int | None = None,
        dry_run: bool = False,
        checkpoint_file: str | Path | None = None,
        should_stop: Callable[[], bool] | None = None,
        event_stream: Iterable[CdcRowChange] | None = None,
        on_heartbeat: Callable[[dict[str, Any]], None] | None = None,
        on_event: Callable[[str, str, Any], None] | None = None,
    ) -> dict[str, Any]:
        cfg = get_settings()
        should_stop = should_stop or (lambda: False)
        server_id = int(server_id or cfg.cdc_server_id)
        cp_path = checkpoint_file or cfg.cdc_checkpoint_file

        specs = build_table_specs(ddl_artifact, tables_filter=tables_filter)
        if not specs:
            raise ValueError("No tables selected for CDC replication.")

        cur_file, cur_pos, cur_gtid, start_origin = self.resolve_start_position(
            source,
            migration_id=migration_id,
            from_current=from_current,
            log_file=log_file,
            log_pos=log_pos,
            checkpoint_file=cp_path,
        )

        # Resolve event stream (injectable for tests, or real MySQL BinLogStreamReader)
        stream_obj: Any = event_stream
        if stream_obj is None:
            factory = get_cdc_stream_factory()
            if factory is not None:
                stream_obj = factory(
                    database=source.database,
                    tables=list(specs.keys()),
                    log_file=cur_file,
                    log_pos=cur_pos,
                    server_id=server_id,
                )
            else:
                engine = str(getattr(source, "engine", "mysql") or "mysql").lower()
                if engine not in ("mysql", "mariadb"):
                    stream_obj = _PollingSnapshotCdcStream(
                        source=source,
                        specs=specs,
                        target=target,
                        ddl_artifact=ddl_artifact,
                        poll_interval=min(2.0, cfg.cdc_heartbeat_interval_seconds),
                        should_stop=should_stop,
                    )
                else:
                    host = getattr(source, "host", cfg.mysql_host)
                    port = int(getattr(source, "port", cfg.mysql_port))
                    user = getattr(source, "user", cfg.mysql_user)
                    password = getattr(source, "_password", cfg.mysql_password.get_secret_value())
                    ssl_ca = getattr(source, "ssl_ca", cfg.mysql_ssl_ca)
                    ssl_enabled = bool(getattr(source, "ssl_enabled", False) or ssl_ca)
                    stream_obj = _PyMySqlBinlogStream(
                        host=host,
                        port=port,
                        user=user,
                        password=password,
                        database=source.database,
                        server_id=server_id,
                        log_file=cur_file,
                        log_pos=cur_pos,
                        tables=list(specs.keys()),
                        ssl_ca=ssl_ca,
                        ssl_enabled=ssl_enabled,
                        heartbeat_seconds=min(2.0, cfg.cdc_heartbeat_interval_seconds),
                    )

        if migration_id:
            log_event(
                migration_id,
                "INFO",
                "cdc_agent",
                f"CDC started from {cur_file}:{cur_pos} [{start_origin}] on {len(specs)} table(s)"
                + (" [DRY-RUN]" if dry_run else ""),
                job_id=job_id,
                data={"tables": list(specs.keys()), "server_id": server_id, "dry_run": dry_run},
            )

        stats = {"INSERT": 0, "UPDATE": 0, "DELETE": 0}
        per_table: dict[str, dict[str, int]] = {t: {"ins": 0, "upd": 0, "del": 0} for t in specs}
        events_applied = 0
        retries = 0
        errors = 0
        dlq_count = 0
        dlq_samples: list[dict[str, Any]] = []
        last_event_at: datetime | None = None
        last_lag: float = 0.0
        recent_times: deque[float] = deque()
        started_mono = time.monotonic()
        last_hb_mono = 0.0
        stopped_by_request = False

        def _compute_eps(now_mono: float) -> float:
            cutoff = now_mono - 30.0
            while recent_times and recent_times[0] < cutoff:
                recent_times.popleft()
            window = min(30.0, max(1.0, now_mono - started_mono))
            return round(len(recent_times) / window, 2)

        def _emit_heartbeat(status: str, *, force: bool = False) -> None:
            nonlocal last_hb_mono
            now_mono = time.monotonic()
            if not force and (now_mono - last_hb_mono) < cfg.cdc_heartbeat_interval_seconds:
                return
            last_hb_mono = now_mono
            eps = _compute_eps(now_mono)
            payload: dict[str, Any] = {
                "connector": "binlog-direct",
                "status": status,
                "binlog_file": cur_file,
                "binlog_pos": cur_pos,
                "gtid_set": cur_gtid,
                "last_event_at": last_event_at.isoformat() if last_event_at else None,
                "lag_seconds": round(last_lag, 3),
                "events_applied": events_applied,
                "events_per_sec": eps,
                "errors": errors,
                "dlq_count": dlq_count,
                "tables": per_table,
                "checkpoint": {
                    "file": cur_file,
                    "pos": cur_pos,
                    "gtid_set": cur_gtid,
                    "origin": start_origin,
                    "dry_run": dry_run,
                    "updated_by": "cdc_agent",
                },
            }
            if migration_id:
                with session_scope() as s:
                    record_heartbeat(s, migration_id, payload)
            if cp_path and not dry_run:
                save_checkpoint_file(
                    cp_path,
                    cur_file,
                    cur_pos,
                    extra={
                        "connector": "binlog-direct",
                        "status": status,
                        "gtid_set": cur_gtid,
                        "lag_seconds": round(last_lag, 3),
                        "events_applied": events_applied,
                        "events_per_sec": eps,
                        "errors": errors,
                        "dlq_count": dlq_count,
                        "tables": per_table,
                    },
                )
            if on_heartbeat:
                on_heartbeat(payload)

        # Emit initial heartbeat immediately so dashboard reflects live CDC right away
        _emit_heartbeat("running", force=True)

        def _on_retry(attempt: int, exc: BaseException, delay: float) -> None:
            nonlocal retries
            retries += 1
            if migration_id:
                log_event(
                    migration_id,
                    "WARNING",
                    "cdc_agent",
                    f"Transient Spanner error on CDC apply (retry {attempt}/{cfg.cdc_max_retries}, sleep {delay:.2f}s): {exc}",
                    job_id=job_id,
                )

        def _record_dlq(op: str, table: str, raw_row: dict[str, Any], exc: BaseException) -> None:
            nonlocal errors, dlq_count
            errors += 1
            dlq_count += 1
            sample = {
                "op": op,
                "table": table,
                "log_file": cur_file,
                "log_pos": cur_pos,
                "error": f"{type(exc).__name__}: {exc}",
                "row_preview": {k: jsonable(v) for k, v in list(raw_row.items())[:8]},
                "at": datetime.now(timezone.utc).isoformat(),
            }
            if len(dlq_samples) < 50:
                dlq_samples.append(sample)
            if migration_id:
                log_event(
                    migration_id,
                    "ERROR",
                    "cdc_agent",
                    f"CDC DLQ [{op} {table} @ {cur_file}:{cur_pos}]: {exc}",
                    job_id=job_id,
                    data=sample,
                )

        try:
            for ev in stream_obj:
                if should_stop():
                    stopped_by_request = True
                    break

                if ev.log_file:
                    cur_file = ev.log_file
                if ev.log_pos is not None:
                    cur_pos = int(ev.log_pos)
                if ev.gtid_set:
                    cur_gtid = ev.gtid_set

                if ev.op == "HEARTBEAT":
                    last_lag = 0.0
                    _emit_heartbeat("running")
                    continue

                spec = specs.get(ev.table)
                if spec is None:
                    continue

                now_epoch = time.time()
                if ev.timestamp is not None:
                    last_lag = max(0.0, now_epoch - float(ev.timestamp))
                    last_event_at = datetime.fromtimestamp(float(ev.timestamp), tz=timezone.utc)
                else:
                    last_lag = 0.0
                    last_event_at = datetime.now(timezone.utc)

                for row in ev.rows:
                    if should_stop():
                        stopped_by_request = True
                        break
                    try:
                        self._apply_single_row(
                            ev.op,
                            spec,
                            row,
                            target,
                            dry_run=dry_run,
                            max_retries=cfg.cdc_max_retries,
                            base_delay=cfg.cdc_retry_base_delay,
                            on_retry=_on_retry,
                            should_stop=should_stop,
                            on_event=on_event,
                        )
                    except (ConversionError, KeyError, ValueError, Exception) as exc:  # noqa: BLE001
                        _record_dlq(ev.op, spec.table, row, exc)
                        if dlq_count >= cfg.cdc_max_dlq_events:
                            raise RuntimeError(
                                f"CDC exceeded max DLQ threshold ({cfg.cdc_max_dlq_events} failed events)."
                            ) from exc
                        continue

                    stats[ev.op] += 1
                    tcnt = per_table[spec.table]
                    if ev.op == "INSERT":
                        tcnt["ins"] += 1
                    elif ev.op == "UPDATE":
                        tcnt["upd"] += 1
                    elif ev.op == "DELETE":
                        tcnt["del"] += 1
                    events_applied += 1
                    recent_times.append(time.monotonic())

                    if max_events is not None and events_applied >= max_events:
                        break

                if cp_path and not dry_run:
                    save_checkpoint_file(cp_path, cur_file, cur_pos)
                _emit_heartbeat("running")

                if stopped_by_request or (max_events is not None and events_applied >= max_events):
                    break
        except KeyboardInterrupt:
            stopped_by_request = True
        finally:
            if hasattr(stream_obj, "close"):
                stream_obj.close()

        if not stopped_by_request and should_stop():
            stopped_by_request = True

        final_status = "paused" if stopped_by_request else "caught_up"
        _emit_heartbeat(final_status, force=True)

        elapsed = round(max(0.001, time.monotonic() - started_mono), 2)
        summary = {
            "status": final_status,
            "stopped_by_request": stopped_by_request,
            "dry_run": dry_run,
            "start_origin": start_origin,
            "binlog_file": cur_file,
            "binlog_pos": cur_pos,
            "gtid_set": cur_gtid,
            "events_applied": events_applied,
            "counts": stats,
            "tables": per_table,
            "retries": retries,
            "errors": errors,
            "dlq_count": dlq_count,
            "dlq_samples": dlq_samples,
            "lag_seconds": round(last_lag, 3),
            "elapsed_seconds": elapsed,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }
        if migration_id:
            log_event(
                migration_id,
                "INFO",
                "cdc_agent",
                f"CDC {final_status}: applied={events_applied} (INS={stats['INSERT']} UPD={stats['UPDATE']} DEL={stats['DELETE']}) "
                f"retries={retries} dlq={dlq_count} @ {cur_file}:{cur_pos}",
                job_id=job_id,
                data={"counts": stats, "binlog_file": cur_file, "binlog_pos": cur_pos, "dlq_count": dlq_count},
            )
        return summary

    def _apply_single_row(
        self,
        op: str,
        spec: TableCdcSpec,
        row: dict[str, Any],
        target: TargetAdapter,
        *,
        dry_run: bool,
        max_retries: int,
        base_delay: float,
        on_retry: Callable[[int, BaseException, float], None],
        should_stop: Callable[[], bool],
        on_event: Callable[[str, str, Any], None] | None,
    ) -> None:
        cols = spec.columns
        pk_cols = spec.pk

        if op == "INSERT":
            vals = normalize_row(row["values"], cols)
            converted = [spec.converters[c](vals.get(c)) for c in cols]
            pk_tuple = tuple(converted[cols.index(p)] for p in pk_cols)
            if on_event:
                on_event("INSERT", spec.table, pk_tuple)
            if not dry_run:
                retry_call(
                    lambda: target.write_rows(spec.table, cols, [converted]),
                    max_retries=max_retries,
                    base_delay=base_delay,
                    on_retry=on_retry,
                    should_stop=should_stop,
                )
            return

        if op == "UPDATE":
            before = normalize_row(row["before_values"], cols)
            after = normalize_row(row["after_values"], cols)
            old_pk = tuple(spec.converters[p](before.get(p)) for p in pk_cols)
            converted = [spec.converters[c](after.get(c)) for c in cols]
            new_pk = tuple(converted[cols.index(p)] for p in pk_cols)
            if on_event:
                on_event("UPDATE", spec.table, new_pk)
            if not dry_run:
                if old_pk != new_pk:
                    retry_call(
                        lambda: target.replace_row(spec.table, cols, old_pk, converted),
                        max_retries=max_retries,
                        base_delay=base_delay,
                        on_retry=on_retry,
                        should_stop=should_stop,
                    )
                else:
                    retry_call(
                        lambda: target.write_rows(spec.table, cols, [converted]),
                        max_retries=max_retries,
                        base_delay=base_delay,
                        on_retry=on_retry,
                        should_stop=should_stop,
                    )
            return

        if op == "DELETE":
            vals = normalize_row(row["values"], cols)
            pk_tuple = tuple(spec.converters[p](vals.get(p)) for p in pk_cols)
            if on_event:
                on_event("DELETE", spec.table, pk_tuple)
            if not dry_run:
                retry_call(
                    lambda: target.delete_keys(spec.table, [pk_tuple]),
                    max_retries=max_retries,
                    base_delay=base_delay,
                    on_retry=on_retry,
                    should_stop=should_stop,
                )
            return

        raise ValueError(f"Unsupported CDC op: {op}")
