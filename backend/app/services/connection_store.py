"""Runtime connection profile store (shared between FastAPI and background worker via control-plane DB).

Precedence for any connector creation:
    1. Explicit per-call / per-migration override (e.g. test-before-save or migration.source_database)
    2. Saved UI connection profile in `connection_configs` table
    3. Environment / `.env` defaults (`get_settings()`)

Secrets (`password`, `credentials_json`) are never returned by public getter helpers.
"""
from __future__ import annotations

import json
import os
import urllib.parse
from typing import Any

from sqlalchemy.orm import Session

from app.config import get_settings
from app.db import session_scope
from app.models import ConnectionConfig, utcnow

SUPPORTED_SOURCE_ENGINES: dict[str, dict[str, Any]] = {
    "mysql": {"label": "MySQL 8.0", "default_port": 3306, "default_user": "root", "default_schema": ""},
    "mariadb": {"label": "MariaDB", "default_port": 3306, "default_user": "root", "default_schema": ""},
    "postgresql": {"label": "PostgreSQL", "default_port": 5432, "default_user": "postgres", "default_schema": "public"},
    "sqlite": {"label": "SQLite", "default_port": 0, "default_user": "", "default_schema": "main"},
    "mssql": {"label": "SQL Server (MSSQL)", "default_port": 1433, "default_user": "sa", "default_schema": "dbo"},
    "oracle": {"label": "Oracle Database", "default_port": 1521, "default_user": "system", "default_schema": ""},
}

_ENGINE_ALIASES: dict[str, str] = {
    "mysql": "mysql",
    "mysql+pymysql": "mysql",
    "mariadb": "mariadb",
    "tidb": "mysql",
    "postgres": "postgresql",
    "postgresql": "postgresql",
    "postgresql+psycopg": "postgresql",
    "postgresql+psycopg2": "postgresql",
    "cockroachdb": "postgresql",
    "sqlite": "sqlite",
    "sqlite3": "sqlite",
    "mssql": "mssql",
    "mssql+pymssql": "mssql",
    "mssql+pyodbc": "mssql",
    "sqlserver": "mssql",
    "tsql": "mssql",
    "oracle": "oracle",
    "oracle+oracledb": "oracle",
}


def normalize_source_engine(raw: str | None) -> str:
    key = (raw or "mysql").strip().lower()
    return _ENGINE_ALIASES.get(key, "mysql")


def parse_connection_uri(uri: str) -> dict[str, Any]:
    """Parse any SQL connection URI (mysql://, postgresql://, sqlite:///, mssql://, oracle://)."""
    text = (uri or "").strip()
    if not text:
        raise ValueError("Connection URI cannot be empty.")
    if "://" not in text:
        raise ValueError("Connection URI must include a scheme, e.g. postgresql://user:pass@host:5432/db or sqlite:///path.db")

    scheme_raw, rest = text.split("://", 1)
    scheme_key = scheme_raw.strip().lower()
    if scheme_key not in _ENGINE_ALIASES:
        raise ValueError(
            f"Unsupported SQL scheme '{scheme_raw}'. Supported: mysql, mariadb, postgresql, postgres, sqlite, mssql, oracle."
        )
    engine = _ENGINE_ALIASES[scheme_key]

    if engine == "sqlite":
        path_part = rest.split("?", 1)[0]
        if path_part.startswith("/") and len(path_part) > 2 and path_part[2] == ":":
            path_part = path_part[1:]  # /C:/foo.db -> C:/foo.db on Windows
        path_part = urllib.parse.unquote(path_part)
        return {
            "engine": "sqlite",
            "host": "local",
            "port": 0,
            "user": "",
            "password": "",
            "database": path_part,
            "schema_name": "main",
            "ssl_enabled": False,
        }

    parsed = urllib.parse.urlsplit(f"{engine}://{rest}")
    meta = SUPPORTED_SOURCE_ENGINES[engine]
    qs = urllib.parse.parse_qs(parsed.query)
    sslmode = (qs.get("sslmode") or qs.get("ssl") or qs.get("ssl-mode") or [""])[0].lower()
    ssl_enabled = sslmode in ("require", "verify-ca", "verify-full", "true", "1", "required", "yes")
    schema_name = (qs.get("schema") or qs.get("currentSchema") or [meta["default_schema"]])[0]
    db_name = urllib.parse.unquote((parsed.path or "").lstrip("/"))

    out: dict[str, Any] = {
        "engine": engine,
        "host": parsed.hostname or "127.0.0.1",
        "port": int(parsed.port or meta["default_port"]),
        "user": urllib.parse.unquote(parsed.username or meta["default_user"]),
        "database": db_name,
        "schema_name": schema_name or meta["default_schema"],
        "ssl_enabled": ssl_enabled,
    }
    if parsed.password is not None:
        out["password"] = urllib.parse.unquote(parsed.password)
    return out


def _load_slot(slot: str, session: Session | None = None) -> dict[str, Any] | None:
    try:
        if session is not None:
            row = session.get(ConnectionConfig, slot)
            return dict(row.config) if row and row.config else None
        with session_scope() as s:
            row = s.get(ConnectionConfig, slot)
            return dict(row.config) if row and row.config else None
    except Exception:  # noqa: BLE001 (table may not exist yet during early boot)
        return None


def get_effective_source_config(
    overrides: dict[str, Any] | None = None,
    session: Session | None = None,
) -> dict[str, Any]:
    """Return full internal SQL source connection parameters (includes secret password for connector use only)."""
    s = get_settings()
    saved = _load_slot("source", session=session)
    ov = dict(overrides or {})
    if ov.get("connection_uri"):
        parsed = parse_connection_uri(str(ov["connection_uri"]))
        ov = {**parsed, **{k: v for k, v in ov.items() if k != "connection_uri" and v is not None}}

    base: dict[str, Any] = {
        "engine": "mysql",
        "host": s.mysql_host,
        "port": s.mysql_port,
        "user": s.mysql_user,
        "password": s.mysql_password.get_secret_value(),
        "database": s.mysql_database,
        "schema_name": "",
        "ssl_ca": s.mysql_ssl_ca,
        "ssl_enabled": bool(s.mysql_ssl_ca),
        "connect_timeout": s.mysql_connect_timeout,
        "read_timeout": s.mysql_read_timeout,
        "origin": "env",
    }
    if saved:
        for k in ("engine", "host", "port", "user", "password", "database", "schema_name", "ssl_ca", "ssl_enabled"):
            if saved.get(k) is not None:
                base[k] = saved[k]
        base["origin"] = "ui_saved"

    if ov.get("engine"):
        base["engine"] = normalize_source_engine(ov["engine"])
    else:
        base["engine"] = normalize_source_engine(base.get("engine"))

    # Explicit overrides (supports both direct keys and migration_options keys)
    if ov.get("host") is not None and ov["host"] != "":
        base["host"] = ov["host"]
    if ov.get("port") is not None:
        base["port"] = int(ov["port"])
    if ov.get("user") is not None and ov["user"] != "":
        base["user"] = ov["user"]
    if ov.get("password") is not None and ov.get("password") != "":
        base["password"] = ov["password"]
    db_name = ov.get("database") or ov.get("source_database")
    if db_name is not None and db_name != "":
        base["database"] = db_name
    elif "database" in ov and ov["database"] == "":
        base["database"] = ""
    if "schema_name" in ov and ov["schema_name"] is not None:
        base["schema_name"] = str(ov["schema_name"]).strip()
    if "ssl_ca" in ov and ov["ssl_ca"] is not None:
        base["ssl_ca"] = ov["ssl_ca"] or None
    if "ssl_enabled" in ov and ov["ssl_enabled"] is not None:
        base["ssl_enabled"] = bool(ov["ssl_enabled"])

    if not base.get("schema_name"):
        base["schema_name"] = SUPPORTED_SOURCE_ENGINES[base["engine"]]["default_schema"]
    base["port"] = int(base["port"]) if base.get("port") is not None else SUPPORTED_SOURCE_ENGINES[base["engine"]]["default_port"]
    return base


def get_effective_target_config(
    overrides: dict[str, Any] | None = None,
    session: Session | None = None,
) -> dict[str, Any]:
    """Return full internal Cloud Spanner parameters (includes credentials_info for connector use only)."""
    s = get_settings()
    saved = _load_slot("target", session=session)
    ov = overrides or {}

    default_auth = (
        "emulator"
        if s.spanner_emulator_host
        else ("credentials_file" if s.google_application_credentials else "adc")
    )
    base: dict[str, Any] = {
        "project": s.spanner_project,
        "instance": s.spanner_instance,
        "database": s.spanner_database,
        "auth_mode": default_auth,  # adc | service_account_json | credentials_file | emulator
        "credentials_path": s.google_application_credentials,
        "credentials_info": None,
        "emulator_host": s.spanner_emulator_host,
        "origin": "env",
    }
    if saved:
        for k in ("project", "instance", "database", "auth_mode", "credentials_path", "credentials_info", "emulator_host"):
            if k in saved and saved[k] is not None:
                base[k] = saved[k]
        base["origin"] = "ui_saved"

    if ov.get("project") is not None and ov.get("project") != "":
        base["project"] = ov["project"]
    inst = ov.get("instance") or ov.get("target_instance")
    if inst:
        base["instance"] = inst
    db_name = ov.get("database") or ov.get("target_database")
    if db_name:
        base["database"] = db_name
    if ov.get("auth_mode"):
        base["auth_mode"] = ov["auth_mode"]
    if "credentials_path" in ov and ov["credentials_path"] is not None:
        base["credentials_path"] = ov["credentials_path"] or None
    if ov.get("credentials_json"):
        base["credentials_info"] = parse_service_account_json(ov["credentials_json"])
    elif ov.get("credentials_info"):
        base["credentials_info"] = ov["credentials_info"]
    elif ov.get("oauth_client_id") or ov.get("oauth_client_secret") or ov.get("oauth_refresh_token"):
        existing_info = dict(base.get("credentials_info") or {})
        base["credentials_info"] = {
            "type": "authorized_user",
            "client_id": (ov.get("oauth_client_id") or existing_info.get("client_id") or "").strip(),
            "client_secret": (ov.get("oauth_client_secret") or existing_info.get("client_secret") or "").strip(),
            "refresh_token": (ov.get("oauth_refresh_token") or existing_info.get("refresh_token") or "").strip(),
            "quota_project_id": base["project"],
        }
    if "emulator_host" in ov and ov["emulator_host"] is not None:
        base["emulator_host"] = ov["emulator_host"] or None

    # Normalize auth_mode consistency
    mode = base["auth_mode"]
    if mode == "adc":
        base["credentials_path"] = None
        base["credentials_info"] = None
        base["emulator_host"] = None
    elif mode == "oauth_manual":
        base["credentials_path"] = None
        base["emulator_host"] = None
        info = base.get("credentials_info") or {}
        if not info.get("client_id") or not info.get("client_secret") or not info.get("refresh_token"):
            raise ValueError(
                "Manual OAuth needs Client ID, Client Secret, and Refresh Token. "
                "Click 'Sign in with Google' to generate the Refresh Token automatically."
            )
    elif mode == "service_account_json":
        base["credentials_path"] = None
        base["emulator_host"] = None
        if not base.get("credentials_info"):
            raise ValueError("Paste or upload a GCP Credentials JSON file first.")
    elif mode == "credentials_file":
        base["credentials_info"] = None
        base["emulator_host"] = None
    elif mode == "emulator":
        base["credentials_path"] = None
        base["credentials_info"] = None

    return base


def load_google_credentials(cfg: dict[str, Any]) -> Any:
    """Credentials for Google services other than Spanner. None means Application Default Credentials."""
    import google.auth

    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
    path = cfg.get("credentials_path")
    if cfg.get("credentials_info"):
        return google.auth.load_credentials_from_dict(cfg["credentials_info"], scopes=scopes)[0]
    if path and os.path.exists(path):
        return google.auth.load_credentials_from_file(path, scopes=scopes)[0]
    return None


def parse_service_account_json(raw: str | dict[str, Any]) -> dict[str, Any]:
    """Validate and parse a GCP credential JSON (supports both service_account and authorized_user OAuth ADC)."""
    if isinstance(raw, dict):
        data = dict(raw)
    else:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid GCP credential JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError("GCP credential JSON must be a JSON object.")
    cred_type = data.get("type")
    if cred_type == "service_account":
        missing = [k for k in ("client_email", "private_key") if not data.get(k)]
        if missing:
            raise ValueError(f"Service account JSON missing required fields: {', '.join(missing)}")
        return data
    if cred_type == "authorized_user":
        missing = [k for k in ("client_id", "client_secret", "refresh_token") if not data.get(k)]
        if missing:
            raise ValueError(f"Authorized user OAuth JSON missing required fields: {', '.join(missing)}")
        return data
    raise ValueError(f"Unsupported GCP credential type '{cred_type}' (expected 'service_account' or 'authorized_user').")


def save_source_config(session: Session, payload: dict[str, Any], actor: str) -> dict[str, Any]:
    existing = _load_slot("source", session=session) or {}
    cfg = get_effective_source_config(session=session)
    if payload.get("connection_uri"):
        parsed = parse_connection_uri(str(payload["connection_uri"]))
        payload = {**parsed, **{k: v for k, v in payload.items() if k != "connection_uri" and v is not None}}

    engine = normalize_source_engine(payload.get("engine") or cfg.get("engine"))
    meta = SUPPORTED_SOURCE_ENGINES[engine]
    default_port = meta["default_port"]
    port_val = int(payload["port"]) if payload.get("port") is not None else (
        default_port if engine != cfg.get("engine") else int(cfg["port"])
    )
    schema_val = (
        str(payload["schema_name"]).strip()
        if payload.get("schema_name") is not None
        else (meta["default_schema"] if engine != cfg.get("engine") else str(cfg.get("schema_name") or meta["default_schema"]))
    )

    merged = {
        "engine": engine,
        "host": (payload.get("host") if payload.get("host") is not None else cfg["host"]).strip() if engine != "sqlite" else "local",
        "port": port_val,
        "user": (payload.get("user") if payload.get("user") is not None else cfg["user"]).strip() if engine != "sqlite" else "",
        "database": (payload.get("database") if payload.get("database") is not None else cfg["database"]).strip(),
        "schema_name": schema_val,
        "ssl_ca": (payload.get("ssl_ca") or "").strip() or None if "ssl_ca" in payload else cfg.get("ssl_ca"),
        "ssl_enabled": bool(payload["ssl_enabled"]) if payload.get("ssl_enabled") is not None else bool(cfg.get("ssl_enabled")),
    }
    # Preserve existing password when the UI submits an empty password field
    if payload.get("password"):
        merged["password"] = payload["password"]
    elif existing.get("password") is not None:
        merged["password"] = existing["password"]
    else:
        merged["password"] = cfg["password"]

    row = session.get(ConnectionConfig, "source")
    if row is None:
        row = ConnectionConfig(slot="source", config=merged, updated_by=actor, updated_at=utcnow())
        session.add(row)
    else:
        row.config = merged
        row.updated_by = actor
        row.updated_at = utcnow()
    session.flush()
    return get_safe_source_info(session=session)


def save_target_config(session: Session, payload: dict[str, Any], actor: str) -> dict[str, Any]:
    existing = _load_slot("target", session=session) or {}
    cfg = get_effective_target_config(session=session)
    auth_mode = payload.get("auth_mode") or cfg["auth_mode"]
    if auth_mode not in ("adc", "service_account_json", "oauth_manual", "credentials_file", "emulator"):
        raise ValueError("auth_mode must be adc | oauth_manual | service_account_json | credentials_file | emulator")

    credentials_info = existing.get("credentials_info")
    if auth_mode == "oauth_manual":
        prev = dict(credentials_info or {})
        cid = (payload.get("oauth_client_id") or prev.get("client_id") or "").strip()
        csec = (payload.get("oauth_client_secret") or prev.get("client_secret") or "").strip()
        rtok = (payload.get("oauth_refresh_token") or prev.get("refresh_token") or "").strip()
        if not (cid and csec and rtok):
            raise ValueError("Manual OAuth requires Client ID, Client Secret, and Refresh Token.")
        credentials_info = {
            "type": "authorized_user",
            "client_id": cid,
            "client_secret": csec,
            "refresh_token": rtok,
            "quota_project_id": (payload.get("project") or cfg["project"]).strip(),
        }
    elif payload.get("credentials_json"):
        credentials_info = parse_service_account_json(payload["credentials_json"])
        inferred_proj = credentials_info.get("project_id") or credentials_info.get("quota_project_id")
        if not payload.get("project") and inferred_proj:
            payload = {**payload, "project": inferred_proj}

    merged = {
        "project": (payload.get("project") if payload.get("project") is not None else cfg["project"]).strip(),
        "instance": (payload.get("instance") or cfg["instance"]).strip(),
        "database": (payload.get("database") or cfg["database"]).strip(),
        "auth_mode": auth_mode,
        "credentials_path": (
            (payload.get("credentials_path") or "").strip() or None
            if "credentials_path" in payload
            else cfg.get("credentials_path")
        ),
        "credentials_info": credentials_info if auth_mode in ("service_account_json", "oauth_manual") else None,
        "emulator_host": (
            (payload.get("emulator_host") or "").strip() or None
            if "emulator_host" in payload
            else cfg.get("emulator_host")
        ),
    }

    row = session.get(ConnectionConfig, "target")
    if row is None:
        row = ConnectionConfig(slot="target", config=merged, updated_by=actor, updated_at=utcnow())
        session.add(row)
    else:
        row.config = merged
        row.updated_by = actor
        row.updated_at = utcnow()
    session.flush()
    return get_safe_target_info(session=session)


def reset_configs(session: Session) -> None:
    for slot in ("source", "target"):
        row = session.get(ConnectionConfig, slot)
        if row is not None:
            session.delete(row)
    session.flush()


def get_safe_source_info(session: Session | None = None) -> dict[str, Any]:
    c = get_effective_source_config(session=session)
    engine = normalize_source_engine(c.get("engine"))
    meta = SUPPORTED_SOURCE_ENGINES[engine]
    if engine == "sqlite":
        dsn = f"sqlite:///{c['database']}"
    else:
        dsn = f"{engine}://{c['user']}@{c['host']}:{c['port']}/{c['database']}"
    return {
        "engine": engine,
        "engine_label": meta["label"],
        "origin": c["origin"],
        "dsn": dsn,
        "host": c["host"],
        "port": c["port"],
        "user": c["user"],
        "database": c["database"],
        "schema_name": c.get("schema_name") or meta["default_schema"],
        "has_password": bool(c.get("password")),
        "ssl_ca": c.get("ssl_ca"),
        "ssl_enabled": bool(c.get("ssl_enabled") or c.get("ssl_ca")),
        "tls": bool(c.get("ssl_enabled") or c.get("ssl_ca")),
        "supported_engines": [
            {"id": k, "label": v["label"], "default_port": v["default_port"], "default_schema": v["default_schema"]}
            for k, v in SUPPORTED_SOURCE_ENGINES.items()
        ],
    }


def get_safe_target_info(session: Session | None = None) -> dict[str, Any]:
    c = get_effective_target_config(session=session)
    info = c.get("credentials_info") or {}
    path = (
        f"projects/{c['project']}/instances/{c['instance']}/databases/{c['database']}"
        + (" (emulator)" if c.get("emulator_host") else "")
    )
    return {
        "engine": "cloud_spanner",
        "origin": c["origin"],
        "path": path,
        "project": c["project"],
        "instance": c["instance"],
        "database": c["database"],
        "auth_mode": c["auth_mode"],
        "credentials_path": c.get("credentials_path"),
        "has_credentials_json": bool(info),
        "oauth_client_id": info.get("client_id") if info.get("type") == "authorized_user" else None,
        "has_oauth_secret": bool(info.get("client_secret")),
        "has_oauth_refresh_token": bool(info.get("refresh_token")),
        "service_account_email": info.get("client_email") or (f"OAuth ({info.get('type')})" if info.get("type") else None),
        "emulator_host": c.get("emulator_host"),
        "emulator": bool(c.get("emulator_host")),
    }
