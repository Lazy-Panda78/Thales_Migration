"""Real-time Change Data Capture (CDC) from MySQL 8.0 binlog to Google Cloud Spanner.

Captures INSERT, UPDATE, and DELETE events using mysql-replication (pymysqlreplication)
and applies them idempotently to Cloud Spanner with checkpointing in .cdc_checkpoint.json.

Prerequisites:
    pip install mysql-replication PyMySQL
    MySQL variables: log_bin=ON, binlog_format=ROW, binlog_row_image=FULL

Environment variables:
    SPANNER_PROJECT_ID   (default: project-e5f241e4-291d-45a2-97c)
    SPANNER_INSTANCE_ID  (default: thales-migration-dev)
    SPANNER_DATABASE_ID  (default: b2b_software_migration)
    MYSQL_HOST           (default: localhost)
    MYSQL_PORT           (default: 3306)
    MYSQL_USER           (default: root)
    MYSQL_PASSWORD       (required)
    MYSQL_DATABASE       (default: b2b_software_migration)
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import mysql.connector
from google.api_core import exceptions as gcp_exceptions
from google.cloud import spanner
from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.row_event import (
    DeleteRowsEvent,
    UpdateRowsEvent,
    WriteRowsEvent,
)

CHECKPOINT_FILE = Path(__file__).with_name(".cdc_checkpoint.json")

TABLE_SCHEMAS: dict[str, dict[str, Any]] = {
    "features": {
        "pk": "feature_id",
        "columns": (
            "feature_id", "feature_code", "feature_name", "software_category",
            "feature_description", "created_at", "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "customers": {
        "pk": "customer_id",
        "columns": (
            "customer_id", "customer_code", "company_name", "contact_name",
            "contact_email", "contact_phone", "industry", "company_size",
            "country_code", "state_region", "city", "postal_code",
            "account_tier", "account_status", "credit_limit", "created_at", "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "products": {
        "pk": "product_id",
        "columns": (
            "product_id", "feature_id", "sku", "product_name",
            "product_description", "software_type", "license_model",
            "billing_cycle", "unit_price", "currency_code", "support_level",
            "product_status", "created_at", "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "orders": {
        "pk": "order_id",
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

RETRYABLE_ERRORS = (
    gcp_exceptions.Aborted,
    gcp_exceptions.ServiceUnavailable,
    gcp_exceptions.DeadlineExceeded,
    gcp_exceptions.ResourceExhausted,
    gcp_exceptions.InternalServerError,
)


def normalize_row(row_dict: dict[str, Any], cols: tuple[str, ...]) -> dict[str, Any]:
    """Map UNKNOWN_COL{i} keys to real column names when binlog_row_metadata=MINIMAL."""
    if cols[0] in row_dict:
        return row_dict
    if any(k.startswith("UNKNOWN_COL") for k in row_dict):
        return {
            cols[i]: row_dict.get(f"UNKNOWN_COL{i}")
            for i in range(len(cols))
        }
    return row_dict


def convert_value(col: str, val: Any, timestamp_cols: set[str]) -> Any:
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


def load_checkpoint() -> tuple[str, int] | None:
    if not CHECKPOINT_FILE.exists():
        return None
    try:
        data = json.loads(CHECKPOINT_FILE.read_text(encoding="utf-8"))
        return str(data["log_file"]), int(data["log_pos"])
    except Exception:
        return None


def save_checkpoint(log_file: str, log_pos: int) -> None:
    tmp = CHECKPOINT_FILE.with_suffix(".tmp")
    tmp.write_text(
        json.dumps(
            {
                "log_file": log_file,
                "log_pos": log_pos,
                "updated_at_utc": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    tmp.replace(CHECKPOINT_FILE)


def get_current_binlog_pos(host: str, port: int, user: str, password: str) -> tuple[str, int]:
    conn = mysql.connector.connect(host=host, port=port, user=user, password=password)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SHOW BINARY LOG STATUS")
        except mysql.connector.Error:
            cur.execute("SHOW MASTER STATUS")
        row = cur.fetchone()
        cur.close()
        if not row:
            raise RuntimeError("MySQL returned no active binary log position.")
        return str(row[0]), int(row[1])
    finally:
        conn.close()


def apply_with_retry(fn, max_retries: int = 5) -> None:
    for attempt in range(1, max_retries + 1):
        try:
            fn()
            return
        except RETRYABLE_ERRORS as exc:
            if attempt == max_retries:
                raise
            delay = min(2 ** attempt, 30)
            print(f"  [retry {attempt}/{max_retries}] transient Spanner error: {exc}. Waiting {delay}s...")
            time.sleep(delay)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stream MySQL binlog CDC events to Cloud Spanner.")
    parser.add_argument("--server-id", type=int, default=100, help="Unique MySQL replication server_id (default: 100).")
    parser.add_argument("--from-current", action="store_true", help="Ignore saved checkpoint and start at current binlog position.")
    parser.add_argument("--log-file", default=None, help="Explicit starting binlog file.")
    parser.add_argument("--log-pos", type=int, default=None, help="Explicit starting binlog position.")
    parser.add_argument("--max-events", type=int, default=None, help="Stop after applying this many row changes (useful for testing).")
    parser.add_argument("--dry-run", action="store_true", help="Print captured CDC events without writing to Spanner.")
    parser.add_argument("--allow-emulator", action="store_true", help="Allow running with SPANNER_EMULATOR_HOST set.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    mysql_host = os.getenv("MYSQL_HOST", "localhost")
    mysql_port = int(os.getenv("MYSQL_PORT", "3306"))
    mysql_user = os.getenv("MYSQL_USER", "root")
    mysql_password = os.getenv("MYSQL_PASSWORD")
    mysql_db = os.getenv("MYSQL_DATABASE", "b2b_software_migration")

    if not mysql_password:
        print('ERROR: Set MYSQL_PASSWORD first: $env:MYSQL_PASSWORD = Read-Host "MySQL password"', file=sys.stderr)
        return 2

    emulator_host = os.getenv("SPANNER_EMULATOR_HOST")
    if emulator_host and not args.allow_emulator and not args.dry_run:
        print(
            f"ERROR: SPANNER_EMULATOR_HOST is set to '{emulator_host}'. "
            "Unset it for Cloud Spanner or pass --allow-emulator.",
            file=sys.stderr,
        )
        return 2

    if args.log_file and args.log_pos is not None:
        log_file, log_pos = args.log_file, args.log_pos
        source = "CLI args"
    elif not args.from_current and (ckpt := load_checkpoint()) is not None:
        log_file, log_pos = ckpt
        source = f"checkpoint ({CHECKPOINT_FILE.name})"
    else:
        log_file, log_pos = get_current_binlog_pos(mysql_host, mysql_port, mysql_user, mysql_password)
        source = "current MySQL binlog head"

    project_id = os.getenv("SPANNER_PROJECT_ID", "project-e5f241e4-291d-45a2-97c")
    instance_id = os.getenv("SPANNER_INSTANCE_ID", "thales-migration-dev")
    database_id = os.getenv("SPANNER_DATABASE_ID", "b2b_software_migration")

    print(f"Starting CDC stream from {log_file}:{log_pos} [{source}]")
    print(f"MySQL schema filter: {mysql_db}.{{{', '.join(TABLE_SCHEMAS)}}}")

    spanner_client = None
    database = None
    if not args.dry_run:
        print(f"Target Spanner: {project_id} / {instance_id} / {database_id}")
        spanner_client = spanner.Client(project=project_id, disable_builtin_metrics=True)
        database = spanner_client.instance(instance_id).database(database_id)
    else:
        print("Mode: DRY-RUN (no writes to Spanner)")

    mysql_conn_settings = {
        "host": mysql_host,
        "port": mysql_port,
        "user": mysql_user,
        "passwd": mysql_password,
    }
    ctl_conn_settings = {**mysql_conn_settings, "database": mysql_db}

    stream = BinLogStreamReader(
        connection_settings=mysql_conn_settings,
        ctl_connection_settings=ctl_conn_settings,
        server_id=args.server_id,
        blocking=True,
        resume_stream=True,
        log_file=log_file,
        log_pos=log_pos,
        only_schemas=[mysql_db],
        only_tables=list(TABLE_SCHEMAS.keys()),
        only_events=[WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent],
        skip_to_timestamp=None,
    )

    stats = {"INSERT": 0, "UPDATE": 0, "DELETE": 0}
    applied = 0

    print("\nListening for MySQL changes... (Press Ctrl+C to stop cleanly)\n")
    try:
        for event in stream:
            table = event.table
            if table not in TABLE_SCHEMAS:
                continue
            spec = TABLE_SCHEMAS[table]
            cols = spec["columns"]
            pk = spec["pk"]
            ts_cols = spec["timestamp_cols"]

            event_file = stream.log_file
            event_pos = stream.log_pos

            if isinstance(event, WriteRowsEvent):
                for row in event.rows:
                    vals = normalize_row(row["values"], cols)
                    pk_val = vals[pk]
                    converted = tuple(convert_value(c, vals.get(c), ts_cols) for c in cols)
                    ts_now = datetime.now().strftime("%H:%M:%S")
                    print(f"[{ts_now}] INSERT {table} ({pk}={pk_val})")
                    if not args.dry_run:
                        def _do_insert(t=table, cs=cols, v=converted):
                            with database.batch() as batch:
                                batch.insert_or_update(table=t, columns=cs, values=[v])
                        apply_with_retry(_do_insert)
                    stats["INSERT"] += 1
                    applied += 1

            elif isinstance(event, UpdateRowsEvent):
                for row in event.rows:
                    before = normalize_row(row["before_values"], cols)
                    after = normalize_row(row["after_values"], cols)
                    old_pk = before[pk]
                    new_pk = after[pk]
                    converted = tuple(convert_value(c, after.get(c), ts_cols) for c in cols)
                    changed_cols = [c for c in cols if before.get(c) != after.get(c)]
                    ts_now = datetime.now().strftime("%H:%M:%S")
                    print(f"[{ts_now}] UPDATE {table} ({pk}={new_pk}) cols={changed_cols}")
                    if not args.dry_run:
                        def _do_update(t=table, cs=cols, v=converted, opk=old_pk, npk=new_pk):
                            with database.batch() as batch:
                                if opk != npk:
                                    batch.delete(table=t, keyset=spanner.KeySet(keys=[(opk,)]))
                                batch.insert_or_update(table=t, columns=cs, values=[v])
                        apply_with_retry(_do_update)
                    stats["UPDATE"] += 1
                    applied += 1

            elif isinstance(event, DeleteRowsEvent):
                for row in event.rows:
                    vals = normalize_row(row["values"], cols)
                    pk_val = vals[pk]
                    ts_now = datetime.now().strftime("%H:%M:%S")
                    print(f"[{ts_now}] DELETE {table} ({pk}={pk_val})")
                    if not args.dry_run:
                        def _do_delete(t=table, p=pk_val):
                            with database.batch() as batch:
                                batch.delete(table=t, keyset=spanner.KeySet(keys=[(p,)]))
                        apply_with_retry(_do_delete)
                    stats["DELETE"] += 1
                    applied += 1

            if not args.dry_run:
                save_checkpoint(event_file, event_pos)

            if args.max_events is not None and applied >= args.max_events:
                print(f"\nReached --max-events={args.max_events}; stopping.")
                break
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        stream.close()
        if spanner_client is not None:
            spanner_client.close()

    print(
        f"\n=== CDC SUMMARY ===\n"
        f"  INSERT: {stats['INSERT']}\n"
        f"  UPDATE: {stats['UPDATE']}\n"
        f"  DELETE: {stats['DELETE']}\n"
        f"  Total:  {applied}"
    )
    if not args.dry_run and stream.log_file:
        print(f"  Saved checkpoint: {stream.log_file}:{stream.log_pos}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
