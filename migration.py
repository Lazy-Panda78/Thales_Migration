"""MySQL to Google Cloud Spanner migration script.

Supports both small sample tests (--limit) and full streaming migration (--full)
across the four B2B software-commerce tables in foreign-key dependency order:
    features -> customers -> products -> orders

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
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import mysql.connector
from google.api_core import exceptions as gcp_exceptions
from google.cloud import spanner

# Ordered so parent tables are migrated before referencing child tables.
TABLE_SCHEMAS: dict[str, dict[str, Any]] = {
    "features": {
        "pk": "feature_id",
        "columns": (
            "feature_id",
            "feature_code",
            "feature_name",
            "software_category",
            "feature_description",
            "created_at",
            "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "customers": {
        "pk": "customer_id",
        "columns": (
            "customer_id",
            "customer_code",
            "company_name",
            "contact_name",
            "contact_email",
            "contact_phone",
            "industry",
            "company_size",
            "country_code",
            "state_region",
            "city",
            "postal_code",
            "account_tier",
            "account_status",
            "credit_limit",
            "created_at",
            "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "products": {
        "pk": "product_id",
        "columns": (
            "product_id",
            "feature_id",
            "sku",
            "product_name",
            "product_description",
            "software_type",
            "license_model",
            "billing_cycle",
            "unit_price",
            "currency_code",
            "support_level",
            "product_status",
            "created_at",
            "updated_at",
        ),
        "timestamp_cols": {"created_at", "updated_at"},
    },
    "orders": {
        "pk": "order_id",
        "columns": (
            "order_id",
            "order_number",
            "line_number",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount_pct",
            "tax_amount",
            "total_amount",
            "currency_code",
            "order_status",
            "payment_status",
            "payment_method",
            "purchase_channel",
            "billing_country",
            "customer_po_reference",
            "order_date",
            "updated_at",
            "order_notes",
        ),
        "timestamp_cols": {"order_date", "updated_at"},
    },
}

DEFAULT_TABLE_ORDER = ("features", "customers", "products", "orders")
CHECKPOINT_FILE = Path(__file__).with_name(".migration_checkpoint.json")
RETRYABLE_ERRORS = (
    gcp_exceptions.Aborted,
    gcp_exceptions.ServiceUnavailable,
    gcp_exceptions.DeadlineExceeded,
    gcp_exceptions.ResourceExhausted,
    gcp_exceptions.InternalServerError,
)


def convert_value(col: str, val: Any, timestamp_cols: set[str]) -> Any:
    if val is None:
        return None
    if col in timestamp_cols and isinstance(val, datetime):
        if val.tzinfo is None:
            return val.replace(tzinfo=timezone.utc)
        return val.astimezone(timezone.utc)
    if isinstance(val, Decimal):
        return val
    return val


def write_batch_with_retry(
    database,
    table: str,
    columns: tuple[str, ...],
    rows: list[tuple[Any, ...]],
    max_retries: int = 5,
) -> None:
    for attempt in range(1, max_retries + 1):
        try:
            with database.batch() as batch:
                batch.insert_or_update(table=table, columns=columns, values=rows)
            return
        except RETRYABLE_ERRORS as exc:
            if attempt == max_retries:
                raise
            delay = min(2 ** attempt, 30)
            print(
                f"  [retry {attempt}/{max_retries}] transient error on {table}: "
                f"{exc}. Waiting {delay}s..."
            )
            time.sleep(delay)


def connect_mysql():
    password = os.getenv("MYSQL_PASSWORD")
    if not password:
        raise RuntimeError(
            "MYSQL_PASSWORD environment variable is not set. "
            'Run: $env:MYSQL_PASSWORD = Read-Host "Enter MySQL password"'
        )
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=password,
        database=os.getenv("MYSQL_DATABASE", "b2b_software_migration"),
    )


def connect_spanner(allow_emulator: bool):
    emulator_host = os.getenv("SPANNER_EMULATOR_HOST")
    if emulator_host and not allow_emulator:
        raise RuntimeError(
            f"SPANNER_EMULATOR_HOST is set to '{emulator_host}'. "
            "Unset it to connect to real Google Cloud Spanner, "
            "or pass --allow-emulator if you intend to target the emulator."
        )

    project_id = os.getenv("SPANNER_PROJECT_ID", "project-e5f241e4-291d-45a2-97c")
    instance_id = os.getenv("SPANNER_INSTANCE_ID", "thales-migration-dev")
    database_id = os.getenv("SPANNER_DATABASE_ID", "b2b_software_migration")

    target = f"EMULATOR ({emulator_host})" if emulator_host else "GOOGLE CLOUD"
    print(
        f"Connecting to Spanner [{target}]: "
        f"{project_id} / {instance_id} / {database_id}"
    )

    client = spanner.Client(project=project_id, disable_builtin_metrics=True)
    instance = client.instance(instance_id)
    database = instance.database(database_id)
    return client, database


def fetch_rows_by_pks(cursor, table: str, pks: list[int]):
    if not pks:
        return []
    spec = TABLE_SCHEMAS[table]
    col_sql = ", ".join(spec["columns"])
    pk = spec["pk"]
    placeholders = ",".join(["%s"] * len(pks))
    sql = f"SELECT {col_sql} FROM {table} WHERE {pk} IN ({placeholders}) ORDER BY {pk} ASC"
    cursor.execute(sql, tuple(pks))
    return cursor.fetchall()


def fetch_sample_with_dependencies(mysql_conn, tables: list[str], limit: int) -> dict[str, list[dict[str, Any]]]:
    """Fetch up to `limit` rows per requested table while guaranteeing parent FK rows exist."""
    data: dict[str, list[dict[str, Any]]] = {}
    cur = mysql_conn.cursor(dictionary=True)
    try:
        needed_customers: set[int] = set()
        needed_products: set[int] = set()
        needed_features: set[int] = set()

        if "orders" in tables:
            cols = ", ".join(TABLE_SCHEMAS["orders"]["columns"])
            cur.execute(f"SELECT {cols} FROM orders ORDER BY order_id ASC LIMIT %s", (limit,))
            orders_rows = cur.fetchall()
            data["orders"] = orders_rows
            needed_customers.update(r["customer_id"] for r in orders_rows)
            needed_products.update(r["product_id"] for r in orders_rows)

        if "products" in tables or needed_products:
            cols = ", ".join(TABLE_SCHEMAS["products"]["columns"])
            prod_rows: dict[int, dict[str, Any]] = {}
            if needed_products:
                for r in fetch_rows_by_pks(cur, "products", sorted(needed_products)):
                    prod_rows[r["product_id"]] = r
            if "products" in tables and len(prod_rows) < limit:
                cur.execute(f"SELECT {cols} FROM products ORDER BY product_id ASC LIMIT %s", (limit,))
                for r in cur.fetchall():
                    if len(prod_rows) >= limit and r["product_id"] not in prod_rows:
                        continue
                    prod_rows[r["product_id"]] = r
            data["products"] = [prod_rows[k] for k in sorted(prod_rows)]
            needed_features.update(r["feature_id"] for r in data["products"])

        if "customers" in tables or needed_customers:
            cols = ", ".join(TABLE_SCHEMAS["customers"]["columns"])
            cust_rows: dict[int, dict[str, Any]] = {}
            if needed_customers:
                for r in fetch_rows_by_pks(cur, "customers", sorted(needed_customers)):
                    cust_rows[r["customer_id"]] = r
            if "customers" in tables and len(cust_rows) < limit:
                cur.execute(f"SELECT {cols} FROM customers ORDER BY customer_id ASC LIMIT %s", (limit,))
                for r in cur.fetchall():
                    if len(cust_rows) >= limit and r["customer_id"] not in cust_rows:
                        continue
                    cust_rows[r["customer_id"]] = r
            data["customers"] = [cust_rows[k] for k in sorted(cust_rows)]

        if "features" in tables or needed_features:
            cols = ", ".join(TABLE_SCHEMAS["features"]["columns"])
            feat_rows: dict[int, dict[str, Any]] = {}
            if needed_features:
                for r in fetch_rows_by_pks(cur, "features", sorted(needed_features)):
                    feat_rows[r["feature_id"]] = r
            if "features" in tables and len(feat_rows) < limit:
                cur.execute(f"SELECT {cols} FROM features ORDER BY feature_id ASC LIMIT %s", (limit,))
                for r in cur.fetchall():
                    if len(feat_rows) >= limit and r["feature_id"] not in feat_rows:
                        continue
                    feat_rows[r["feature_id"]] = r
            data["features"] = [feat_rows[k] for k in sorted(feat_rows)]
    finally:
        cur.close()
    return data


def write_rows(
    database,
    table: str,
    raw_rows: list[dict[str, Any]],
    batch_size: int,
    dry_run: bool,
) -> int:
    spec = TABLE_SCHEMAS[table]
    cols = spec["columns"]
    ts_cols = spec["timestamp_cols"]
    t0 = time.time()
    converted = [
        tuple(convert_value(c, r[c], ts_cols) for c in cols)
        for r in raw_rows
    ]
    total = 0
    for i in range(0, len(converted), batch_size):
        chunk = converted[i : i + batch_size]
        if not dry_run:
            write_batch_with_retry(database, table, cols, chunk)
        total += len(chunk)
    elapsed = time.time() - t0
    mode = "DRY-RUN" if dry_run else "DONE"
    print(f"[{table}] {mode}: {total:,} rows in {elapsed:.2f}s")
    return total


def load_checkpoint() -> dict[str, int]:
    if not CHECKPOINT_FILE.exists():
        return {}
    try:
        data = json.loads(CHECKPOINT_FILE.read_text(encoding="utf-8"))
        return {k: int(v) for k, v in data.items()}
    except Exception:
        return {}


def save_checkpoint(checkpoint: dict[str, int]) -> None:
    tmp = CHECKPOINT_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(checkpoint, indent=2), encoding="utf-8")
    tmp.replace(CHECKPOINT_FILE)


def get_mysql_total_rows(mysql_conn, table: str, start_pk: int, pk: str) -> int:
    cur = mysql_conn.cursor()
    try:
        cur.execute(f"SELECT COUNT(*) FROM {table} WHERE {pk} > %s", (start_pk,))
        return int(cur.fetchone()[0])
    finally:
        cur.close()


def migrate_table_full(
    mysql_conn,
    database,
    table: str,
    batch_size: int,
    workers: int,
    start_pk: int,
    dry_run: bool,
    checkpoint: dict[str, int],
) -> int:
    spec = TABLE_SCHEMAS[table]
    cols = spec["columns"]
    pk = spec["pk"]
    ts_cols = spec["timestamp_cols"]
    col_sql = ", ".join(cols)

    expected_rows = get_mysql_total_rows(mysql_conn, table, start_pk, pk)
    print(
        f"\n[{table}] Migrating full table: ~{expected_rows:,} rows remaining "
        f"(start_pk > {start_pk:,}, batch_size={batch_size}, workers={workers})..."
    )
    if expected_rows == 0:
        print(f"[{table}] Nothing left to migrate.")
        return 0

    t0 = time.time()
    total = 0
    last_log_total = 0
    last_pk = start_pk
    cursor = mysql_conn.cursor(dictionary=True)

    # Track contiguous committed PKs so checkpointing never skips a row.
    pending_batches: list[tuple[int, Future | None, int]] = []  # (batch_seq, future, end_pk)
    completed_end_pks: dict[int, tuple[int, int]] = {}  # seq -> (end_pk, row_count)
    next_seq = 0
    commit_seq = 0
    max_in_flight = max(1, workers * 2)

    def drain(block_all: bool = False) -> None:
        nonlocal total, commit_seq, last_log_total
        while pending_batches and (block_all or len(pending_batches) >= max_in_flight):
            futures = [f for _, f, _ in pending_batches if f is not None]
            if futures:
                done, _ = wait(
                    futures,
                    return_when="ALL_COMPLETED" if block_all else FIRST_COMPLETED,
                )
            else:
                done = set()

            still_pending = []
            for seq, fut, end_pk in pending_batches:
                if fut is None or fut in done:
                    if fut is not None:
                        row_count = fut.result()
                    else:
                        row_count = 0
                    completed_end_pks[seq] = (end_pk, row_count)
                else:
                    still_pending.append((seq, fut, end_pk))
            pending_batches[:] = still_pending

            # Advance checkpoint only across contiguous completed batches.
            progressed = False
            while commit_seq in completed_end_pks:
                end_pk, row_count = completed_end_pks.pop(commit_seq)
                total += row_count
                if not dry_run:
                    checkpoint[table] = end_pk
                commit_seq += 1
                progressed = True

            if progressed and not dry_run:
                save_checkpoint(checkpoint)

            if total - last_log_total >= max(batch_size * 10, 10_000) or (block_all and total > last_log_total):
                elapsed = time.time() - t0
                rate = total / elapsed if elapsed > 0 else 0
                pct = (total / expected_rows * 100) if expected_rows else 100.0
                rem_rows = max(0, expected_rows - total)
                eta_s = (rem_rows / rate) if rate > 0 else 0
                print(
                    f"  [{table}] {total:,}/{expected_rows:,} ({pct:5.1f}%) | "
                    f"{rate:,.0f} rows/s | ETA {eta_s / 60:.1f} min | last_pk={checkpoint.get(table, last_pk):,}"
                )
                last_log_total = total

    def submit_chunk(chunk_rows: list[tuple[Any, ...]]) -> int:
        write_batch_with_retry(database, table, cols, chunk_rows)
        return len(chunk_rows)

    try:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            while True:
                sql = (
                    f"SELECT {col_sql} FROM {table} "
                    f"WHERE {pk} > %s ORDER BY {pk} ASC LIMIT %s"
                )
                cursor.execute(sql, (last_pk, batch_size))
                raw_rows = cursor.fetchall()
                if not raw_rows:
                    break

                end_pk = int(raw_rows[-1][pk])
                last_pk = end_pk
                converted = [
                    tuple(convert_value(c, r[c], ts_cols) for c in cols)
                    for r in raw_rows
                ]

                if dry_run:
                    total += len(converted)
                    if total - last_log_total >= max(batch_size * 20, 20_000):
                        elapsed = time.time() - t0
                        print(f"  [{table}] DRY-RUN {total:,}/{expected_rows:,} ({total / elapsed:,.0f} rows/s)")
                        last_log_total = total
                else:
                    fut = executor.submit(submit_chunk, converted)
                    pending_batches.append((next_seq, fut, end_pk))
                    next_seq += 1
                    if len(pending_batches) >= max_in_flight:
                        drain(block_all=False)

            if not dry_run:
                drain(block_all=True)
    finally:
        cursor.close()

    elapsed = time.time() - t0
    mode = "DRY-RUN" if dry_run else "DONE"
    rate = total / elapsed if elapsed > 0 else 0
    print(f"[{table}] {mode}: {total:,} rows in {elapsed:.1f}s ({rate:,.0f} rows/s)")
    return total


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Migrate MySQL data to Cloud Spanner.")
    parser.add_argument(
        "--tables",
        default=",".join(DEFAULT_TABLE_ORDER),
        help="Comma-separated tables in dependency order.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Max rows per table (recommended for initial cloud verification).",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Migrate all rows from selected tables (no row limit).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Rows per Spanner batch mutation (default: 500; 1000 is safe for orders).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=2,
        help="Parallel Spanner write workers for --full mode (default: 2).",
    )
    parser.add_argument(
        "--start-pk",
        type=int,
        default=None,
        help="Resume single-table --full migration strictly after this primary key.",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume --full migration from .migration_checkpoint.json.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Read and convert from MySQL without writing to Spanner.",
    )
    parser.add_argument(
        "--allow-emulator",
        action="store_true",
        help="Allow running while SPANNER_EMULATOR_HOST is set.",
    )
    args = parser.parse_args()
    if args.full and args.limit is not None:
        parser.error("Use either --limit or --full, not both.")
    if not args.full and args.limit is None:
        # Safe default: never accidentally trigger a multi-million-row migration.
        args.limit = 10
    if args.batch_size < 1:
        parser.error("--batch-size must be >= 1")
    if args.workers < 1:
        parser.error("--workers must be >= 1")
    if args.start_pk is not None and (not args.full or "," in args.tables):
        parser.error("--start-pk can only be used with --full and a single table.")
    return args


def main() -> int:
    args = parse_args()
    tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    unknown = [t for t in tables if t not in TABLE_SCHEMAS]
    if unknown:
        print(f"ERROR: Unknown tables: {unknown}", file=sys.stderr)
        return 2

    print("Connecting to MySQL...")
    mysql_conn = connect_mysql()
    print("MySQL connected.")

    spanner_client = None
    database = None
    if not args.dry_run:
        spanner_client, database = connect_spanner(allow_emulator=args.allow_emulator)

    summary: dict[str, int] = {}
    checkpoint = load_checkpoint() if args.resume else {}

    try:
        if args.limit is not None:
            print(f"\nFetching FK-consistent sample (limit={args.limit})...")
            sample_data = fetch_sample_with_dependencies(mysql_conn, tables, args.limit)
            for table in DEFAULT_TABLE_ORDER:
                if table in sample_data:
                    summary[table] = write_rows(
                        database=database,
                        table=table,
                        raw_rows=sample_data[table],
                        batch_size=args.batch_size,
                        dry_run=args.dry_run,
                    )
        else:
            for table in tables:
                if args.start_pk is not None:
                    start_pk = args.start_pk
                elif args.resume:
                    start_pk = checkpoint.get(table, -1)
                else:
                    start_pk = -1
                summary[table] = migrate_table_full(
                    mysql_conn=mysql_conn,
                    database=database,
                    table=table,
                    batch_size=args.batch_size,
                    workers=args.workers,
                    start_pk=start_pk,
                    dry_run=args.dry_run,
                    checkpoint=checkpoint,
                )
    except KeyboardInterrupt:
        print(
            "\nInterrupted! Progress saved in .migration_checkpoint.json. "
            "Resume with: python migration.py --full --resume",
            file=sys.stderr,
        )
        return 130
    finally:
        mysql_conn.close()
        if spanner_client is not None:
            spanner_client.close()

    print("\n=== MIGRATION SUMMARY ===")
    for table, count in summary.items():
        print(f"  {table}: {count:,} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
