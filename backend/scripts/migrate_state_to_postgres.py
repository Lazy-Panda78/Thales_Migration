"""Idempotently migrate control-plane metadata from local SQLite (state.db) to PostgreSQL (e.g., Google Cloud SQL)."""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

# Ensure `backend/` is on sys.path when invoked as `python scripts/migrate_state_to_postgres.py`
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.db import Base
from app.models import (
    Artifact,
    AuditEvent,
    BulkCheckpoint,
    BulkTableProgress,
    CdcCheckpoint,
    CdcDeadLetter,
    CdcFile,
    CdcHeartbeat,
    CdcIssue,
    CdcParkedKey,
    CdcStream,
    CdcTableBoundary,
    ConnectionConfig,
    Job,
    LogEvent,
    ManualCheck,
    MetricSample,
    Migration,
    StateTransition,
)

# Parent-first FK order
ORDERED_MODELS = [
    ConnectionConfig,
    Migration,
    Job,
    StateTransition,
    AuditEvent,
    Artifact,
    BulkTableProgress,
    BulkCheckpoint,
    LogEvent,
    MetricSample,
    CdcHeartbeat,
    CdcCheckpoint,
    CdcDeadLetter,
    CdcStream,
    CdcFile,
    CdcParkedKey,
    CdcTableBoundary,
    CdcIssue,
    ManualCheck,
]

SERIAL_TABLES = [
    "state_transitions",
    "audit_events",
    "artifacts",
    "bulk_table_progress",
    "bulk_checkpoints",
    "log_events",
    "metric_samples",
    "cdc_heartbeats",
    "cdc_dead_letters",
    "cdc_files",
    "cdc_parked_keys",
    "cdc_issues",
    "manual_checks",
]


def _normalize_pg(url: str) -> str:
    if url.startswith("postgres://"):
        return "postgresql+psycopg://" + url[len("postgres://") :]
    if url.startswith("postgresql://"):
        return "postgresql+psycopg://" + url[len("postgresql://") :]
    return url


def _make_engine(url: str):
    url = _normalize_pg(url)
    if url.startswith("sqlite"):
        return create_engine(url, connect_args={"check_same_thread": False})
    kwargs: dict = {"pool_pre_ping": True}
    if "pooler." in url or "neon.tech" in url or ":6432/" in url:
        kwargs["connect_args"] = {"prepare_threshold": None}
    return create_engine(url, **kwargs)


def migrate_state(source_url: str, pg_url: str, batch_size: int = 500) -> dict[str, int]:
    src_engine = _make_engine(source_url)
    dst_engine = _make_engine(pg_url)

    # Create all control-plane tables on target PostgreSQL
    Base.metadata.create_all(dst_engine)

    copied: dict[str, int] = {}
    is_pg = dst_engine.dialect.name == "postgresql"

    with Session(src_engine) as src, Session(dst_engine) as dst:
        existing = set(inspect(src_engine).get_table_names())  # older state databases lack newer tables
        for model in ORDERED_MODELS:
            if model.__tablename__ not in existing:
                copied[model.__tablename__] = 0
                continue
            rows = list(src.scalars(select(model)))
            cols = [c.name for c in model.__table__.columns]
            payloads = [{c: getattr(row, c) for c in cols} for row in rows]
            if payloads:
                if is_pg:
                    for i in range(0, len(payloads), batch_size):
                        stmt = pg_insert(model.__table__).values(payloads[i : i + batch_size]).on_conflict_do_nothing()
                        dst.execute(stmt)
                else:
                    for data in payloads:
                        dst.merge(model(**data))
                dst.commit()
            copied[model.__tablename__] = len(payloads)

        # Advance PostgreSQL sequences so future inserts never collide with migrated IDs
        if is_pg:
            for tbl in SERIAL_TABLES:
                dst.execute(
                    text(
                        f"SELECT setval(pg_get_serial_sequence('{tbl}', 'id'), "
                        f"COALESCE((SELECT MAX(id) FROM {tbl}), 1), true)"
                    )
                )
            dst.commit()

    src_engine.dispose()
    dst_engine.dispose()
    return copied


def main() -> None:
    parser = argparse.ArgumentParser(description="Migrate local state.db metadata to PostgreSQL / Google Cloud SQL.")
    parser.add_argument("--source", default="sqlite:///./state.db", help="Source SQLite SQLAlchemy URL")
    parser.add_argument("--target", default=None, help="Target PostgreSQL SQLAlchemy URL (defaults to STATE_DB_URL)")
    args = parser.parse_args()

    target_url = args.target or os.getenv("STATE_DB_URL") or get_settings().state_db_url
    if not target_url.startswith("postgresql"):
        raise SystemExit(f"Target STATE_DB_URL must be PostgreSQL, got: {target_url[:30]}...")

    counts = migrate_state(args.source, target_url)
    print("State migration to PostgreSQL complete:")
    for tbl, cnt in counts.items():
        print(f"  {tbl:<22} {cnt} row(s)")


if __name__ == "__main__":
    main()
