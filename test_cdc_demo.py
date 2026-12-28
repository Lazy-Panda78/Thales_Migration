"""Interactive end-to-end CDC verification test against MySQL + Cloud Spanner.

Performs INSERT, UPDATE, and DELETE on a temporary synthetic customer_id (9999999)
in MySQL, pausing after each step so you can verify replication in Cloud Spanner.
Never modifies existing dataset records.
"""

from __future__ import annotations

import os
import time
from datetime import datetime

import mysql.connector
from google.cloud import spanner

TEST_ID = 9_999_999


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
    password = os.getenv("MYSQL_PASSWORD")
    if not password:
        print('ERROR: Set MYSQL_PASSWORD first: $env:MYSQL_PASSWORD = Read-Host "MySQL password"')
        return 2

    project_id = os.getenv("SPANNER_PROJECT_ID", "project-e5f241e4-291d-45a2-97c")
    instance_id = os.getenv("SPANNER_INSTANCE_ID", "thales-migration-dev")
    database_id = os.getenv("SPANNER_DATABASE_ID", "b2b_software_migration")

    conn = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=password,
        database=os.getenv("MYSQL_DATABASE", "b2b_software_migration"),
    )
    sp_client = spanner.Client(project=project_id, disable_builtin_metrics=True)
    database = sp_client.instance(instance_id).database(database_id)

    try:
        cur = conn.cursor()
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
        wait_for_state(database, lambda r: r is not None and r[2] == "Pune", "INSERT replicated")

        print(f"\n2) MySQL UPDATE customer_id={TEST_ID} (city='Bengaluru', credit_limit=750000.00)")
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        cur.execute(
            "UPDATE customers SET city='Bengaluru', credit_limit=750000.00, updated_at=%s WHERE customer_id=%s",
            (now, TEST_ID),
        )
        conn.commit()
        wait_for_state(
            database,
            lambda r: r is not None and r[2] == "Bengaluru" and str(r[3]) == "750000",
            "UPDATE replicated",
        )

        print(f"\n3) MySQL DELETE customer_id={TEST_ID}")
        cur.execute("DELETE FROM customers WHERE customer_id=%s", (TEST_ID,))
        conn.commit()
        wait_for_state(database, lambda r: r is None, "DELETE replicated")

        cur.close()
    finally:
        conn.close()
        sp_client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
