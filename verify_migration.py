"""Verify Google Cloud Spanner tables and compare with MySQL source.

Environment variables:
    SPANNER_PROJECT_ID   (default: project-e5f241e4-291d-45a2-97c)
    SPANNER_INSTANCE_ID  (default: thales-migration-dev)
    SPANNER_DATABASE_ID  (default: b2b_software_migration)
    MYSQL_HOST           (default: localhost)
    MYSQL_PORT           (default: 3306)
    MYSQL_USER           (default: root)
    MYSQL_PASSWORD       (optional; if unset, MySQL comparison is skipped)
    MYSQL_DATABASE       (default: b2b_software_migration)
"""

from __future__ import annotations

import argparse
import os
import sys

import mysql.connector
from google.cloud import spanner

TABLES = ("features", "customers", "products", "orders")

SAMPLE_QUERIES = {
    "features": "SELECT feature_id, feature_code, software_category, feature_name FROM features ORDER BY feature_id LIMIT 5",
    "customers": "SELECT customer_id, customer_code, company_name, city, credit_limit FROM customers ORDER BY customer_id LIMIT 5",
    "products": "SELECT product_id, feature_id, sku, product_name, unit_price FROM products ORDER BY product_id LIMIT 5",
    "orders": "SELECT order_id, order_number, customer_id, product_id, total_amount, order_status FROM orders ORDER BY order_id LIMIT 5",
}

ORPHAN_CHECKS = {
    "orphan_product_feature_refs": (
        "SELECT COUNT(*) FROM products p "
        "LEFT JOIN features f ON p.feature_id = f.feature_id "
        "WHERE f.feature_id IS NULL"
    ),
    "orphan_order_customer_refs": (
        "SELECT COUNT(*) FROM orders o "
        "LEFT JOIN customers c ON o.customer_id = c.customer_id "
        "WHERE c.customer_id IS NULL"
    ),
    "orphan_order_product_refs": (
        "SELECT COUNT(*) FROM orders o "
        "LEFT JOIN products p ON o.product_id = p.product_id "
        "WHERE p.product_id IS NULL"
    ),
}


def get_mysql_counts() -> dict[str, int] | None:
    password = os.getenv("MYSQL_PASSWORD")
    if not password:
        print("NOTE: MYSQL_PASSWORD not set; skipping MySQL source count comparison.\n")
        return None
    conn = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=password,
        database=os.getenv("MYSQL_DATABASE", "b2b_software_migration"),
    )
    try:
        cur = conn.cursor()
        counts = {}
        for table in TABLES:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            counts[table] = cur.fetchone()[0]
        cur.close()
        return counts
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Spanner data and optionally compare with MySQL.")
    parser.add_argument("--allow-emulator", action="store_true")
    parser.add_argument("--samples", action="store_true", help="Print sample rows from each Spanner table.")
    args = parser.parse_args()

    emulator_host = os.getenv("SPANNER_EMULATOR_HOST")
    if emulator_host and not args.allow_emulator:
        print(
            f"ERROR: SPANNER_EMULATOR_HOST is set to '{emulator_host}'. "
            "Unset it for cloud verification or pass --allow-emulator.",
            file=sys.stderr,
        )
        return 2

    project_id = os.getenv("SPANNER_PROJECT_ID", "project-e5f241e4-291d-45a2-97c")
    instance_id = os.getenv("SPANNER_INSTANCE_ID", "thales-migration-dev")
    database_id = os.getenv("SPANNER_DATABASE_ID", "b2b_software_migration")

    print(f"Verifying Spanner: {project_id} / {instance_id} / {database_id}\n")

    mysql_counts = get_mysql_counts()

    client = spanner.Client(project=project_id, disable_builtin_metrics=True)
    try:
        database = client.instance(instance_id).database(database_id)
        print("=== ROW COUNTS ===")
        print(f"{'Table':<12} {'Spanner':>12} {'MySQL':>12} {'Match?':>10}")
        print("-" * 50)
        for table in TABLES:
            with database.snapshot() as snapshot:
                sp_count = list(snapshot.execute_sql(f"SELECT COUNT(*) FROM {table}"))[0][0]
            if mysql_counts is not None:
                my_count = mysql_counts[table]
                status = "MATCH" if sp_count == my_count else "DIFF"
                print(f"{table:<12} {sp_count:>12,} {my_count:>12,} {status:>10}")
            else:
                print(f"{table:<12} {sp_count:>12,} {'(skipped)':>12} {'-':>10}")

        print("\n=== REFERENTIAL INTEGRITY (SPANNER) ===")
        for name, sql in ORPHAN_CHECKS.items():
            # Fresh single-use snapshot per query prevents exceeding Spanner's 1h retention limit.
            with database.snapshot() as snapshot:
                orphans = list(snapshot.execute_sql(sql))[0][0]
            print(f"  {name}: {orphans} ({'OK' if orphans == 0 else 'FAIL'})")

        if args.samples:
            print("\n=== SAMPLE ROWS (SPANNER) ===")
            for table in TABLES:
                print(f"\n[{table}]")
                with database.snapshot() as snapshot:
                    for row in snapshot.execute_sql(SAMPLE_QUERIES[table]):
                        print(" ", row)
    finally:
        client.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
