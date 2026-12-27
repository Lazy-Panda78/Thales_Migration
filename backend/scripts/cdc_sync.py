"""Standalone CLI for real-time MySQL 8.0 binlog CDC -> Google Cloud Spanner.

Integrated from `Thales_Migration/cdc_sync.py`. Can run:
1. Completely standalone (writing `.cdc_checkpoint.json`), OR
2. Connected to the FastAPI control plane (`--api-url http://localhost:8000 --migration-id <id>`)
   to push live heartbeats, lag, and per-table counters into the Migration Dashboard.

Usage:
    python scripts/cdc_sync.py --from-current
    python scripts/cdc_sync.py --from-current --migration-id <id> --api-url http://localhost:8000
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

# Allow running directly as `python scripts/cdc_sync.py` from backend/
BACKEND_ROOT = Path(__file__).resolve().parent.parent
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

import requests

from app.agents.cdc_agent import CDCAgent
from app.connectors.mysql_client import MySQLSource
from app.connectors.spanner_client import SpannerTarget

DEFAULT_CHECKPOINT_FILE = BACKEND_ROOT / ".cdc_checkpoint.json"


def _env_first(*names: str, default: str = "") -> str:
    for n in names:
        v = os.getenv(n)
        if v:
            return v
    return default


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stream MySQL binlog CDC events to Cloud Spanner.")
    parser.add_argument("--server-id", type=int, default=100, help="Unique MySQL replication server_id (default: 100).")
    parser.add_argument("--from-current", action="store_true", help="Ignore saved checkpoint and start at current binlog position.")
    parser.add_argument("--log-file", default=None, help="Explicit starting binlog file.")
    parser.add_argument("--log-pos", type=int, default=None, help="Explicit starting binlog position.")
    parser.add_argument("--max-events", type=int, default=None, help="Stop after applying this many row changes.")
    parser.add_argument("--dry-run", action="store_true", help="Print captured CDC events without writing to Spanner.")
    parser.add_argument("--allow-emulator", action="store_true", help="Allow running with SPANNER_EMULATOR_HOST set.")
    parser.add_argument("--checkpoint-file", default=str(DEFAULT_CHECKPOINT_FILE), help="Path to JSON checkpoint file.")
    parser.add_argument("--api-url", default=os.getenv("CONTROL_PLANE_URL"), help="Optional FastAPI control plane base URL for heartbeats.")
    parser.add_argument("--migration-id", default=os.getenv("MIGRATION_ID"), help="Migration ID for heartbeat reporting.")
    parser.add_argument("--api-key", default=os.getenv("API_KEY"), help="Optional X-API-Key header for control plane.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    mysql_host = _env_first("MYSQL_HOST", default="localhost")
    mysql_port = int(_env_first("MYSQL_PORT", default="3306"))
    mysql_user = _env_first("MYSQL_USER", default="root")
    mysql_password = _env_first("MYSQL_PASSWORD")
    mysql_db = _env_first("MYSQL_DATABASE")
    if not mysql_db:
        print("ERROR: Set MYSQL_DATABASE in your environment.", file=sys.stderr)
        return 2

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

    project_id = _env_first("SPANNER_PROJECT", "SPANNER_PROJECT_ID")
    instance_id = _env_first("SPANNER_INSTANCE", "SPANNER_INSTANCE_ID")
    database_id = _env_first("SPANNER_DATABASE", "SPANNER_DATABASE_ID")
    if not args.dry_run and not (project_id and instance_id and database_id):
        print(
            "ERROR: Set SPANNER_PROJECT, SPANNER_INSTANCE, and SPANNER_DATABASE in your environment.",
            file=sys.stderr,
        )
        return 2
    creds_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if creds_path and not os.path.exists(creds_path):
        creds_path = None

    source = MySQLSource(
        host=mysql_host,
        port=mysql_port,
        user=mysql_user,
        password=mysql_password,
        database=mysql_db,
        ssl_ca=os.getenv("MYSQL_SSL_CA") or None,
    )
    target = SpannerTarget(
        project=project_id,
        instance_id=instance_id,
        database_id=database_id,
        credentials_path=creds_path,
        emulator_host=emulator_host,
    )

    def _push_heartbeat(payload: dict[str, Any]) -> None:
        if not (args.api_url and args.migration_id):
            return
        headers = {"Content-Type": "application/json"}
        if args.api_key:
            headers["X-API-Key"] = args.api_key
        try:
            requests.post(
                f"{args.api_url.rstrip('/')}/api/migrations/{args.migration_id}/cdc/heartbeat",
                json=payload,
                headers=headers,
                timeout=2,
            )
        except Exception as exc:  # noqa: BLE001
            print(f"  [heartbeat warning] failed to post to control plane: {exc}", file=sys.stderr)

    def _print_event(op: str, table: str, pk_tuple: Any) -> None:
        ts_now = datetime.now().strftime("%H:%M:%S")
        pk_display = pk_tuple[0] if isinstance(pk_tuple, tuple) and len(pk_tuple) == 1 else pk_tuple
        print(f"[{ts_now}] {op} {table} (pk={pk_display})")

    print(f"MySQL source: {mysql_user}@{mysql_host}:{mysql_port}/{mysql_db}")
    print(f"Target Spanner: {project_id} / {instance_id} / {database_id}" + (" (DRY-RUN)" if args.dry_run else ""))
    if args.api_url and args.migration_id:
        print(f"Control-plane heartbeats: {args.api_url.rstrip('/')}/api/migrations/{args.migration_id}/cdc/heartbeat")
    print("Listening for MySQL changes... (Press Ctrl+C to stop cleanly)\n")

    try:
        summary = CDCAgent().run(
            target=target,
            source=source,
            server_id=args.server_id,
            from_current=args.from_current,
            log_file=args.log_file,
            log_pos=args.log_pos,
            max_events=args.max_events,
            dry_run=args.dry_run,
            checkpoint_file=args.checkpoint_file,
            on_heartbeat=_push_heartbeat,
            on_event=_print_event,
        )
    finally:
        source.close()
        target.close()

    counts = summary["counts"]
    print(
        f"\n=== CDC SUMMARY ===\n"
        f"  INSERT: {counts['INSERT']}\n"
        f"  UPDATE: {counts['UPDATE']}\n"
        f"  DELETE: {counts['DELETE']}\n"
        f"  Total:  {summary['events_applied']}\n"
        f"  Errors: {summary['errors']} (DLQ: {summary['dlq_count']})\n"
        f"  Checkpoint: {summary['binlog_file']}:{summary['binlog_pos']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
