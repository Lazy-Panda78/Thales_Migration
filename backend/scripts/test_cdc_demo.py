"""Interactive end-to-end CDC verification test against MySQL + Cloud Spanner.

Integrated from `Thales_Migration/test_cdc_demo.py`.
Performs INSERT, UPDATE, and DELETE on a temporary synthetic customer_id (9999999)
in MySQL and polls Cloud Spanner to confirm real-time replication. Never modifies
existing dataset records.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime

import pymysql
from google.cloud import spanner

TEST_ID = 9_999_999


def _env_first(*names: str, default: str = "") -> str:
    for n in names:
        v = os.getenv(n)
        if v:
            return v
    return default


def spanner_lookup(database, customer_id: int):
    with database.snapshot() as snap:
        rows = list(
            snap.execute_sql(
                "SELECT customer_id, company_name, city, credit_limit FROM customers WHERE customer_id = @id",
                params={"id": customer_id},
                param_types={"id": spanner.param_types.INT64},
            )
        )
    return rows[0] if rows else None


def wait_for_state(database, expected_fn, label: str, timeout_s: float = 15.0) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        row = spanner_lookup(database, TEST_ID)
        if expected_fn(row):
            print(f"  [PASS] {label} -> Spanner row: {row}")
            return True
        time.sleep(0.5)
    print(f"  [FAIL] Timed out waiting for {label}. Last Spanner row: {spanner_lookup(database, TEST_ID)}")
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify live INSERT/UPDATE/DELETE CDC replication.")
    parser.add_argument("--timeout", type=float, default=15.0, help="Seconds to wait per operation (default: 15).")
    parser.add_argument("--allow-emulator", action="store_true", help="Allow SPANNER_EMULATOR_HOST.")
    args = parser.parse_args()

    password = os.getenv("MYSQL_PASSWORD")
    if not password:
        print('ERROR: Set MYSQL_PASSWORD first: $env:MYSQL_PASSWORD = Read-Host "MySQL password"', file=sys.stderr)
        return 2

    emulator_host = os.getenv("SPANNER_EMULATOR_HOST")
    if emulator_host and not args.allow_emulator:
        print(f"ERROR: SPANNER_EMULATOR_HOST is set to '{emulator_host}'. Pass --allow-emulator or unset it.", file=sys.stderr)
        return 2

    project_id = _env_first("SPANNER_PROJECT", "SPANNER_PROJECT_ID")
    instance_id = _env_first("SPANNER_INSTANCE", "SPANNER_INSTANCE_ID")
    database_id = _env_first("SPANNER_DATABASE", "SPANNER_DATABASE_ID")
    mysql_db = _env_first("MYSQL_DATABASE")
    if not (project_id and instance_id and database_id and mysql_db):
        print(
            "ERROR: Set MYSQL_DATABASE, SPANNER_PROJECT, SPANNER_INSTANCE, and SPANNER_DATABASE in your environment.",
            file=sys.stderr,
        )
        return 2

    conn = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=password,
        database=mysql_db,
        charset="utf8mb4",
    )
    creds = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if creds and os.path.exists(creds) and not emulator_host:
        sp_client = spanner.Client.from_service_account_json(creds, project=project_id, disable_builtin_metrics=True)
    else:
        sp_client = spanner.Client(project=project_id, disable_builtin_metrics=True)
    database = sp_client.instance(instance_id).database(database_id)

    all_ok = True
    try:
        with conn.cursor() as cur:
            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            print(f"\n1) MySQL INSERT customer_id={TEST_ID} (city='Pune')")
            cur.execute(
                """
                INSERT INTO customers (
                    customer_id, customer_code, company_name, contact_name, contact_email,
                    contact_phone, industry, company_size, country_code, state_region,
                    city, postal_code, account_tier, account_status, credit_limit,
                    created_at, updated_at
                ) VALUES (
                    %s, 'B2B-CDC-TEST', 'CDC Demo Corp', 'Test User', 'cdc-test@example-biz.com',
                    '+91-9999999999', 'Information Technology', '51-200', 'IN', 'Maharashtra',
                    'Pune', '411001', 'ENTERPRISE', 'ACTIVE', 500000.00, %s, %s
                )
                """,
                (TEST_ID, now, now),
            )
            conn.commit()
            all_ok &= wait_for_state(database, lambda r: r is not None and r[2] == "Pune", "INSERT replicated", args.timeout)

            print(f"\n2) MySQL UPDATE customer_id={TEST_ID} (city='Bengaluru', credit_limit=750000.00)")
            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            cur.execute(
                "UPDATE customers SET city='Bengaluru', credit_limit=750000.00, updated_at=%s WHERE customer_id=%s",
                (now, TEST_ID),
            )
            conn.commit()
            all_ok &= wait_for_state(
                database,
                lambda r: r is not None and r[2] == "Bengaluru" and str(r[3]) == "750000",
                "UPDATE replicated",
                args.timeout,
            )

            print(f"\n3) MySQL DELETE customer_id={TEST_ID}")
            cur.execute("DELETE FROM customers WHERE customer_id=%s", (TEST_ID,))
            conn.commit()
            all_ok &= wait_for_state(database, lambda r: r is None, "DELETE replicated", args.timeout)
    finally:
        conn.close()
        sp_client.close()

    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
