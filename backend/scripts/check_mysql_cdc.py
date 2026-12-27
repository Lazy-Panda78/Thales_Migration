"""Read-only check of MySQL binary logging settings required for CDC.

Integrated from `Thales_Migration/check_mysql_cdc.py`. Uses the shared `MySQLSource`
connector and `check_mysql_cdc_readiness` helper.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

BACKEND_ROOT = Path(__file__).resolve().parent.parent
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.agents.cdc_agent import check_mysql_cdc_readiness
from app.connectors.mysql_client import MySQLSource


def main() -> int:
    password = os.getenv("MYSQL_PASSWORD")
    if not password:
        print('ERROR: Set MYSQL_PASSWORD first: $env:MYSQL_PASSWORD = Read-Host "MySQL password"', file=sys.stderr)
        return 2

    source = MySQLSource(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=password,
        database=os.getenv("MYSQL_DATABASE", "b2b_software_migration"),
        ssl_ca=os.getenv("MYSQL_SSL_CA") or None,
    )
    try:
        report = check_mysql_cdc_readiness(source)
    finally:
        source.close()

    print("=== MYSQL CDC VARIABLES ===")
    for name, value in sorted(report["variables"].items()):
        print(f"  {name}: {value}")

    print("\n=== BINARY LOG STATUS ===")
    print(" ", report["binlog_position"] or "(no active binary log)")

    print(f"\n=== READINESS: {'PASS' if report['ready'] else 'FAIL'} ===")
    for chk in report["checks"]:
        tag = "PASS" if chk["passed"] else ("FAIL" if chk["required"] else "WARN")
        print(f"  [{tag}] {chk['title']} (value={chk['value']})")

    return 0 if report["ready"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
