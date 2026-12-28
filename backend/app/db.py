"""SQLAlchemy engine/session for the control-plane state store (Postgres in docker, SQLite for dev/tests)."""
from __future__ import annotations

from contextlib import contextmanager
import os
from typing import Iterator

from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.config import get_settings


class Base(DeclarativeBase):
    pass


_engine: Engine | None = None
_SessionLocal: sessionmaker | None = None


def init_engine(url: str | None = None) -> Engine:
    global _engine, _SessionLocal
    if url is None:
        cfg_url = get_settings().state_db_url
        # Support Neon / PaaS standard DATABASE_URL when STATE_DB_URL is not explicitly overridden
        if cfg_url == "sqlite:///./state.db" and os.getenv("DATABASE_URL"):
            url = os.environ["DATABASE_URL"]
        else:
            url = cfg_url
    # Auto-normalize standard Neon/Cloud Postgres URLs (postgresql:// or postgres://) to psycopg v3
    if url.startswith("postgres://"):
        url = "postgresql+psycopg://" + url[len("postgres://") :]
    elif url.startswith("postgresql://"):
        url = "postgresql+psycopg://" + url[len("postgresql://") :]
    kwargs: dict = {"pool_pre_ping": True}
    is_sqlite = url.startswith("sqlite")
    if is_sqlite:
        kwargs["connect_args"] = {"check_same_thread": False, "timeout": 30}
        if ":memory:" in url or url in ("sqlite://", "sqlite:///"):
            kwargs["poolclass"] = StaticPool
    else:
        kwargs.update(pool_size=5, max_overflow=10, pool_recycle=300)
        if url.startswith("postgresql+psycopg") and ("pooler." in url or "neon.tech" in url or "pgbouncer=true" in url or ":6432/" in url):
            # PgBouncer / Neon pooler: server-side prepared statements are not safe.
            kwargs["connect_args"] = {"prepare_threshold": None}
            url = url.replace("&pgbouncer=true", "").replace("?pgbouncer=true", "")
    _engine = create_engine(url, **kwargs)

    if is_sqlite:
        @event.listens_for(_engine, "connect")
        def _sqlite_pragmas(dbapi_conn, _):  # pragma: no cover - trivial
            cur = dbapi_conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL")
            cur.execute("PRAGMA busy_timeout=30000")
            cur.close()

    _SessionLocal = sessionmaker(bind=_engine, expire_on_commit=False)
    return _engine


def get_engine() -> Engine:
    if _engine is None:
        init_engine()
    return _engine  # type: ignore[return-value]


def get_sessionmaker() -> sessionmaker:
    if _SessionLocal is None:
        init_engine()
    return _SessionLocal  # type: ignore[return-value]


def create_all() -> None:
    from app import models  # noqa: F401  (register models)

    Base.metadata.create_all(get_engine())


@contextmanager
def session_scope() -> Iterator[Session]:
    session = get_sessionmaker()()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def get_db() -> Iterator[Session]:
    """FastAPI dependency."""
    session = get_sessionmaker()()
    try:
        yield session
    finally:
        session.close()
