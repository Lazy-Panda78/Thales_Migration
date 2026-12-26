"""Read-only check of MySQL binary logging settings required for CDC."""

import os
import mysql.connector

def main() -> int:
    password = os.getenv("MYSQL_PASSWORD")
    if not password:
        print('ERROR: Set MYSQL_PASSWORD first: $env:MYSQL_PASSWORD = Read-Host "MySQL password"')
        return 2

    conn = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=password,
        database=os.getenv("MYSQL_DATABASE", "b2b_software_migration"),
    )
    try:
        cur = conn.cursor()
        print("=== MYSQL CDC VARIABLES ===")
        cur.execute(
            "SHOW VARIABLES WHERE Variable_name IN "
            "('version', 'log_bin', 'binlog_format', 'binlog_row_image', 'server_id', 'gtid_mode', 'enforce_gtid_consistency')"
        )
        for name, value in sorted(cur.fetchall()):
            print(f"  {name}: {value}")

        print("\n=== BINARY LOG STATUS ===")
        try:
            cur.execute("SHOW BINARY LOG STATUS")
        except mysql.connector.Error:
            cur.execute("SHOW MASTER STATUS")
        rows = cur.fetchall()
        print(" ", rows if rows else "(no active binary log)")
        cur.close()
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
