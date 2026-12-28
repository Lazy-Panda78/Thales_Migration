"""Neon Realtime live-SQL capability sealing (Compact JWE A256GCM v2, matching @neon/realtime/server)."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import time
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.config import get_settings

SECRET_PREFIX = "nrt_live_1"
KEY_BYTES = 32
IV_BYTES = 12
TAG_BYTES = 16
SEALED_QUERY_LIFETIME_SECONDS = 60
FINGERPRINT_DOMAIN = b"neon-live-query-fingerprint-v1\x00"
PG_TEXT_OID = 25

# Whitelisted deterministic, read-only SQL queries (every table has a primary key and no RLS).
STREAM_QUERIES: dict[str, str] = {
    "migration": (
        "SELECT id, name, source_database, target_instance, target_database, state, paused_from_state, updated_at "
        "FROM migrations WHERE id = $1"
    ),
    "bulk": (
        "SELECT id, table_name, load_order, status, total_rows, rows_copied, batches_committed, retries, "
        "rejected_rows, rows_per_sec, eta_seconds, last_error "
        "FROM bulk_table_progress WHERE migration_id = $1 ORDER BY load_order ASC"
    ),
    "jobs": (
        "SELECT id, type, status, error, worker_id, created_at, started_at, finished_at "
        "FROM jobs WHERE migration_id = $1 ORDER BY created_at DESC LIMIT 20"
    ),
    "logs": (
        "SELECT id, level, source, message, created_at "
        "FROM log_events WHERE migration_id = $1 ORDER BY id DESC LIMIT 100"
    ),
    "state_history": (
        "SELECT id, from_state, to_state, actor, reason, created_at "
        "FROM state_transitions WHERE migration_id = $1 ORDER BY id DESC LIMIT 30"
    ),
}


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _compact_json(obj: Any) -> bytes:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def parse_realtime_secret(secret: str) -> bytes:
    if not secret or not secret.startswith(SECRET_PREFIX):
        raise ValueError("Invalid Neon Realtime secret prefix")
    encoded = secret[len(SECRET_PREFIX) :]
    padded = encoded + "=" * ((4 - len(encoded) % 4) % 4)
    key = base64.urlsafe_b64decode(padded.encode("ascii"))
    if len(key) != KEY_BYTES or _b64url(key) != encoded:
        raise ValueError("Invalid Neon Realtime secret key length or encoding")
    return key


def is_realtime_enabled() -> bool:
    cfg = get_settings()
    if not (cfg.neon_realtime_url and cfg.neon_realtime_secret):
        return False
    # Realtime only runs against PostgreSQL / Neon (not local SQLite)
    db_url = cfg.state_db_url
    if db_url == "sqlite:///./state.db" and os.getenv("DATABASE_URL"):
        db_url = os.environ["DATABASE_URL"]
    return db_url.startswith("postgres")


def seal_live_query(
    sql: str,
    params: list[tuple[int, str | None]],
    *,
    secret: str | None = None,
    database: str | None = None,
    debug_mode: bool = False,
) -> dict[str, Any]:
    """Seal a parameterized read-only SQL query into a Neon Realtime Compact-JWE capability."""
    cfg = get_settings()
    raw_secret = secret or (cfg.neon_realtime_secret.get_secret_value() if cfg.neon_realtime_secret else "")
    key = parse_realtime_secret(raw_secret)
    db_name = database or cfg.neon_realtime_db or "neondb"

    encoded_params = [
        {"type_oid": oid, "value": None if val is None else _b64(val.encode("utf-8"))}
        for oid, val in params
    ]
    canonical = {"sql": sql, "parameters": encoded_params}
    fp = hashlib.sha256(FINGERPRINT_DOMAIN + _compact_json(canonical)).hexdigest()

    issued_at = int(time.time())
    expires_at = issued_at + SEALED_QUERY_LIFETIME_SECONDS

    header = {"alg": "dir", "enc": "A256GCM", "v": 2}
    claims = {
        "v": 2,
        "aud": "realtime-proxy",
        "database": db_name,
        "error_details": "full" if debug_mode else "safe",
        "issuer": {
            "sdk": "javascript",
            "release_line": "0.2",
            "query_source": "custom",
        },
        "query_fingerprint": fp,
        "sql": sql,
        "parameters": encoded_params,
        "iat": issued_at,
        "exp": expires_at,
    }

    encoded_header = _b64url(_compact_json(header))
    iv = os.urandom(IV_BYTES)
    encrypted = AESGCM(key).encrypt(iv, _compact_json(claims), encoded_header.encode("ascii"))
    ciphertext = encrypted[:-TAG_BYTES]
    tag = encrypted[-TAG_BYTES:]
    capability = f"{encoded_header}..{_b64url(iv)}.{_b64url(ciphertext)}.{_b64url(tag)}"

    return {
        "capability": capability,
        "queryFingerprint": fp,
        "expiresAt": expires_at * 1000,
        "issuedAt": issued_at * 1000,
    }


def seal_migration_stream(migration_id: str, stream: str) -> dict[str, Any]:
    if stream not in STREAM_QUERIES:
        raise ValueError(f"Unknown realtime stream '{stream}'. Allowed: {sorted(STREAM_QUERIES)}")
    return seal_live_query(
        STREAM_QUERIES[stream],
        [(PG_TEXT_OID, migration_id)],
    )
