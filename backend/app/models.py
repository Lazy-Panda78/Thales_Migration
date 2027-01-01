"""Control-plane ORM models: migrations, state history, jobs, artifacts, progress, checkpoints, logs, metrics, CDC."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base

JsonType = JSON().with_variant(JSONB(), "postgresql")
IdInt = BigInteger().with_variant(Integer(), "sqlite")  # sqlite autoincrement needs INTEGER


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def new_id() -> str:
    return uuid.uuid4().hex[:16]


class Migration(Base):
    __tablename__ = "migrations"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(200))
    source_database: Mapped[str] = mapped_column(String(200))
    target_instance: Mapped[str] = mapped_column(String(200))
    target_database: Mapped[str] = mapped_column(String(200))
    state: Mapped[str] = mapped_column(String(40), default="CREATED", index=True)
    paused_from_state: Mapped[str | None] = mapped_column(String(40), nullable=True)
    options: Mapped[dict[str, Any]] = mapped_column(JsonType, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class StateTransition(Base):
    __tablename__ = "state_transitions"

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    from_state: Mapped[str] = mapped_column(String(40))
    to_state: Mapped[str] = mapped_column(String(40))
    actor: Mapped[str] = mapped_column(String(100))
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class AuditEvent(Base):
    __tablename__ = "audit_events"

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str | None] = mapped_column(String(36), index=True, nullable=True)
    actor: Mapped[str] = mapped_column(String(100))
    action: Mapped[str] = mapped_column(String(100))
    details: Mapped[dict[str, Any]] = mapped_column(JsonType, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    type: Mapped[str] = mapped_column(String(40))
    status: Mapped[str] = mapped_column(String(20), default="queued", index=True)
    params: Mapped[dict[str, Any]] = mapped_column(JsonType, default=dict)
    result: Mapped[dict[str, Any] | None] = mapped_column(JsonType, nullable=True)
    progress: Mapped[dict[str, Any] | None] = mapped_column(JsonType, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, default=3)
    stop_requested: Mapped[bool] = mapped_column(Boolean, default=False)
    requested_by: Mapped[str] = mapped_column(String(100), default="system")
    worker_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class Artifact(Base):
    """Versioned outputs of agents: schema inventory, compatibility report, DDL, reports..."""

    __tablename__ = "artifacts"
    __table_args__ = (UniqueConstraint("migration_id", "kind", "version"),)

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    kind: Mapped[str] = mapped_column(String(50), index=True)
    version: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(20), default="draft")  # draft|approved|superseded|final
    checksum: Mapped[str | None] = mapped_column(String(64), nullable=True)
    content: Mapped[dict[str, Any]] = mapped_column(JsonType, default=dict)
    job_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    approved_by: Mapped[str | None] = mapped_column(String(100), nullable=True)
    approved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class BulkTableProgress(Base):
    __tablename__ = "bulk_table_progress"
    __table_args__ = (UniqueConstraint("migration_id", "table_name"),)

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    table_name: Mapped[str] = mapped_column(String(200))
    load_order: Mapped[int] = mapped_column(Integer, default=0)
    status: Mapped[str] = mapped_column(String(20), default="pending")  # pending|running|completed|skipped|failed|paused
    total_rows: Mapped[int] = mapped_column(BigInteger, default=0)
    rows_copied: Mapped[int] = mapped_column(BigInteger, default=0)
    bytes_copied: Mapped[int] = mapped_column(BigInteger, default=0)
    batches_committed: Mapped[int] = mapped_column(Integer, default=0)
    retries: Mapped[int] = mapped_column(Integer, default=0)
    rejected_rows: Mapped[int] = mapped_column(Integer, default=0)
    rows_per_sec: Mapped[float] = mapped_column(Float, default=0.0)
    eta_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class BulkCheckpoint(Base):
    """One row per (table, partition). last_pk is the keyset cursor of the last committed batch."""

    __tablename__ = "bulk_checkpoints"
    __table_args__ = (UniqueConstraint("migration_id", "table_name", "partition_id"),)

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    table_name: Mapped[str] = mapped_column(String(200))
    partition_id: Mapped[int] = mapped_column(Integer)
    lower_bound: Mapped[Any] = mapped_column(JsonType, nullable=True)
    upper_bound: Mapped[Any] = mapped_column(JsonType, nullable=True)
    last_pk: Mapped[Any] = mapped_column(JsonType, nullable=True)
    rows_copied: Mapped[int] = mapped_column(BigInteger, default=0)
    status: Mapped[str] = mapped_column(String(20), default="pending")  # pending|running|completed|failed
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class LogEvent(Base):
    __tablename__ = "log_events"

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str | None] = mapped_column(String(36), index=True, nullable=True)
    job_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    level: Mapped[str] = mapped_column(String(10))
    source: Mapped[str] = mapped_column(String(50))
    message: Mapped[str] = mapped_column(Text)
    data: Mapped[dict[str, Any] | None] = mapped_column(JsonType, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class MetricSample(Base):
    __tablename__ = "metric_samples"

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(String(36), index=True)
    name: Mapped[str] = mapped_column(String(60), index=True)
    value: Mapped[float] = mapped_column(Float)
    labels: Mapped[dict[str, Any] | None] = mapped_column(JsonType, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class CdcHeartbeat(Base):
    """Status pushed by (or polled from) the CDC process owned by the CDC team. Read-only for this backend."""

    __tablename__ = "cdc_heartbeats"

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(String(36), index=True)
    connector: Mapped[str] = mapped_column(String(50), default="binlog-direct")
    status: Mapped[str] = mapped_column(String(20), default="running")
    binlog_file: Mapped[str | None] = mapped_column(String(200), nullable=True)
    binlog_pos: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    gtid_set: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_event_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    lag_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    events_applied: Mapped[int] = mapped_column(BigInteger, default=0)
    events_per_sec: Mapped[float | None] = mapped_column(Float, nullable=True)
    errors: Mapped[int] = mapped_column(Integer, default=0)
    dlq_count: Mapped[int] = mapped_column(Integer, default=0)
    tables: Mapped[dict[str, Any] | None] = mapped_column(JsonType, nullable=True)
    checkpoint: Mapped[dict[str, Any] | None] = mapped_column(JsonType, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class CdcCheckpoint(Base):
    """Last source position whose changes are all on the target. Always a transaction boundary."""

    __tablename__ = "cdc_checkpoints"

    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), primary_key=True)
    log_file: Mapped[str] = mapped_column(String(200))
    log_pos: Mapped[int] = mapped_column(BigInteger)
    gtid_set: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class CdcDeadLetter(Base):
    """A change the target rejected. Stores the key only: replay re-reads the current row from the source."""

    __tablename__ = "cdc_dead_letters"

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    table_name: Mapped[str] = mapped_column(String(200))
    source_op: Mapped[str] = mapped_column(String(10))
    source_pk: Mapped[Any] = mapped_column(JsonType)
    key_hash: Mapped[str] = mapped_column(String(64), index=True)
    status: Mapped[str] = mapped_column(String(20), default="pending", index=True)  # pending|replayed|superseded|discarded
    error: Mapped[str] = mapped_column(Text)
    log_file: Mapped[str | None] = mapped_column(String(200), nullable=True)
    log_pos: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)  # replay attempts
    resolved_by: Mapped[str | None] = mapped_column(String(100), nullable=True)
    resolution_note: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class CdcStream(Base):
    """The managed change stream that feeds one migration."""

    __tablename__ = "cdc_streams"

    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), primary_key=True)
    stream_name: Mapped[str] = mapped_column(String(300))  # projects/.../streams/... or "local-files"
    prefix: Mapped[str] = mapped_column(String(700))  # where its files are, inside the object store
    start_file: Mapped[str] = mapped_column(String(200))
    start_pos: Mapped[int] = mapped_column(BigInteger)
    server_uuid: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tables: Mapped[Any] = mapped_column(JsonType, default=list)  # tables the stream was created with
    state: Mapped[str] = mapped_column(String(30), default="NOT_STARTED")
    errors: Mapped[Any] = mapped_column(JsonType, nullable=True)
    freshness_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    unsupported_events: Mapped[int] = mapped_column(BigInteger, default=0)
    checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class CdcFile(Base):
    """One change file. ``applied`` means every event in it is on the target, parked, or a stored dead letter."""

    __tablename__ = "cdc_files"
    __table_args__ = (UniqueConstraint("migration_id", "name", "generation"),)

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    name: Mapped[str] = mapped_column(String(1024))
    generation: Mapped[str] = mapped_column(String(40), default="")
    size: Mapped[int] = mapped_column(BigInteger, default=0)
    table_name: Mapped[str | None] = mapped_column(String(200), nullable=True)
    status: Mapped[str] = mapped_column(String(20), default="found", index=True)  # found|applied
    events: Mapped[int] = mapped_column(BigInteger, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)  # when the file was written
    applied_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class CdcParkedKey(Base):
    """A key that needs its current source row, for example because its parent has not arrived yet. No row values."""

    __tablename__ = "cdc_parked_keys"
    __table_args__ = (UniqueConstraint("migration_id", "key_hash"),)

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    table_name: Mapped[str] = mapped_column(String(200))
    source_pk: Mapped[Any] = mapped_column(JsonType)
    key_hash: Mapped[str] = mapped_column(String(64))
    source_op: Mapped[str] = mapped_column(String(10))
    log_file: Mapped[str] = mapped_column(String(200))
    log_pos: Mapped[int] = mapped_column(BigInteger)
    reason: Mapped[str] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class CdcTableBoundary(Base):
    """Source position before a single table was reloaded. Older events for that table are ignored."""

    __tablename__ = "cdc_table_boundaries"

    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), primary_key=True)
    table_name: Mapped[str] = mapped_column(String(200), primary_key=True)
    log_file: Mapped[str] = mapped_column(String(200))
    log_pos: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class CdcIssue(Base):
    """A problem that replication cannot fix alone. Any open issue blocks cutover."""

    __tablename__ = "cdc_issues"

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    table_name: Mapped[str] = mapped_column(String(200))  # "*" for the whole stream
    kind: Mapped[str] = mapped_column(String(30))  # column_added|schema_changed|row_count|unsupported_events
    action: Mapped[str] = mapped_column(String(20))  # approve_ddl|reload|investigate
    detail: Mapped[str] = mapped_column(Text)
    pauses_table: Mapped[bool] = mapped_column(Boolean, default=False)
    status: Mapped[str] = mapped_column(String(20), default="open", index=True)  # open|resolved
    resolved_by: Mapped[str | None] = mapped_column(String(100), nullable=True)
    resolution_note: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class ManualCheck(Base):
    """Operator-confirmed checklist items for readiness / cutover / rollback."""

    __tablename__ = "manual_checks"
    __table_args__ = (UniqueConstraint("migration_id", "key"),)

    id: Mapped[int] = mapped_column(IdInt, primary_key=True, autoincrement=True)
    migration_id: Mapped[str] = mapped_column(ForeignKey("migrations.id", ondelete="CASCADE"), index=True)
    key: Mapped[str] = mapped_column(String(60))
    status: Mapped[str] = mapped_column(String(20), default="pending")  # pending|done|not_applicable
    note: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_by: Mapped[str | None] = mapped_column(String(100), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class ConnectionConfig(Base):
    """Runtime source (MySQL) and target (Cloud Spanner) connection profiles shared by API and worker."""

    __tablename__ = "connection_configs"

    slot: Mapped[str] = mapped_column(String(20), primary_key=True)  # 'source' | 'target'
    config: Mapped[dict[str, Any]] = mapped_column(JsonType, default=dict)
    updated_by: Mapped[str | None] = mapped_column(String(100), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)
