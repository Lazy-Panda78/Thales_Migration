"""Connection configuration, inspection, database discovery & live health test endpoints."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import secrets
import threading
import urllib.parse
import urllib.request
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.agents.cdc_agent import check_mysql_cdc_readiness
from app.api.deps import get_actor, require_api_key
from app.config import get_settings
from app.connectors.factory import make_source, make_target
from app.connectors.spanner_client import ensure_emulator_database
from app.db import get_db, session_scope
from app.services.connection_store import (
    get_effective_target_config,
    get_safe_source_info,
    get_safe_target_info,
    parse_connection_uri,
    reset_configs,
    save_source_config,
    save_target_config,
)
from app.services.events import audit

router = APIRouter(prefix="/api/connections", tags=["connections"])

_PENDING_OAUTH: dict[str, dict[str, str]] = {}
_GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
_GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
_SPANNER_SCOPES = (
    "https://www.googleapis.com/auth/cloud-platform "
    "https://www.googleapis.com/auth/spanner.admin "
    "https://www.googleapis.com/auth/spanner.data"
)


class SourceConnectionPayload(BaseModel):
    engine: str | None = None  # mysql | mariadb | postgresql | sqlite | mssql | oracle
    host: str | None = None
    port: int | None = Field(default=None, ge=0, le=65535)
    user: str | None = None
    password: str | None = None
    database: str | None = None
    schema_name: str | None = None
    ssl_enabled: bool | None = None
    ssl_ca: str | None = None
    connection_uri: str | None = None


class ParseUriPayload(BaseModel):
    uri: str


class TargetConnectionPayload(BaseModel):
    project: str | None = None
    instance: str | None = None
    database: str | None = None
    auth_mode: str | None = None  # adc | oauth_manual | service_account_json | credentials_file | emulator
    credentials_path: str | None = None
    credentials_json: str | None = None
    oauth_client_id: str | None = None
    oauth_client_secret: str | None = None
    oauth_refresh_token: str | None = None
    emulator_host: str | None = None


@router.get("/info")
def connection_info(db: Session = Depends(get_db)) -> dict[str, Any]:
    s = get_settings()
    return {
        "source": get_safe_source_info(session=db),
        "target": get_safe_target_info(session=db),
        "state_store": {
            "backend": "postgresql" if s.state_db_url.startswith("postgresql") else "sqlite",
            "execution_mode": s.execution_mode,
        },
    }


@router.put("/source", dependencies=[Depends(require_api_key)])
def update_source_connection(
    body: SourceConnectionPayload,
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    info = save_source_config(db, body.model_dump(exclude_none=True), actor=actor)
    audit(db, None, actor, "source_connection_updated", {"dsn": info["dsn"], "tls": info["tls"]})
    db.commit()
    return {"saved": True, "source": info}


@router.put("/target", dependencies=[Depends(require_api_key)])
def update_target_connection(
    body: TargetConnectionPayload,
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    try:
        info = save_target_config(db, body.model_dump(exclude_none=True), actor=actor)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    audit(db, None, actor, "target_connection_updated", {"path": info["path"], "auth_mode": info["auth_mode"]})
    db.commit()
    return {"saved": True, "target": info}


@router.post("/reset", dependencies=[Depends(require_api_key)])
def reset_connections(
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    reset_configs(db)
    audit(db, None, actor, "connections_reset_to_env", {})
    db.commit()
    return {"reset": True, "source": get_safe_source_info(session=db), "target": get_safe_target_info(session=db)}


@router.post("/source/parse-uri", dependencies=[Depends(require_api_key)])
def parse_source_uri(body: ParseUriPayload) -> dict[str, Any]:
    try:
        parsed = parse_connection_uri(body.uri)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, "config": parsed}


@router.post("/source/databases", dependencies=[Depends(require_api_key)])
def list_source_databases(body: SourceConnectionPayload | None = None) -> dict[str, Any]:
    opts = body.model_dump(exclude_none=True) if body else {}
    engine = (opts.get("engine") or "mysql").lower()
    # Allow connecting without a pre-selected database for MySQL/MariaDB; Postgres needs default 'postgres'
    if engine in ("mysql", "mariadb"):
        opts["database"] = ""
    elif engine == "postgresql" and not opts.get("database"):
        opts["database"] = "postgres"
    try:
        src = make_source(opts)
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}", "databases": []}
    try:
        if hasattr(src, "list_databases"):
            dbs = src.list_databases()
        else:
            dbs = [getattr(src, "database", "")]
        return {"ok": True, "databases": dbs}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}", "databases": []}
    finally:
        src.close()


@router.post("/source/test", dependencies=[Depends(require_api_key)])
def test_source(body: SourceConnectionPayload | None = None) -> dict[str, Any]:
    opts = body.model_dump(exclude_none=True) if body else {}
    try:
        src = make_source(opts)
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    try:
        res = src.ping()
        engine = getattr(src, "engine", "mysql")
        res.setdefault("engine", engine)
        try:
            res["binlog_position"] = src.binlog_position()
            res["read_only"] = src.is_read_only()
            if engine in ("mysql", "mariadb"):
                cdc_check = check_mysql_cdc_readiness(src)
                res["cdc_ready"] = cdc_check["ready"]
                res["cdc_errors"] = cdc_check["errors"]
            elif engine == "postgresql":
                pg_vars = src.server_variables(("wal_level", "max_replication_slots", "max_wal_senders"))
                wal_ok = str(pg_vars.get("wal_level", "")).lower() == "logical"
                res["cdc_ready"] = wal_ok
                res["cdc_errors"] = [] if wal_ok else [f"wal_level={pg_vars.get('wal_level', 'unknown')} (needs 'logical' for logical CDC)"]
            else:
                res["cdc_ready"] = False
                res["cdc_errors"] = []
        except Exception:  # noqa: BLE001
            pass
        return res
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        src.close()


@router.post("/target/test", dependencies=[Depends(require_api_key)])
def test_target(body: TargetConnectionPayload | None = None) -> dict[str, Any]:
    opts = body.model_dump(exclude_none=True) if body else {}
    try:
        tgt = make_target(opts)
    except ValueError as exc:
        return {"ok": False, "error": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    try:
        return tgt.ping()
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        tgt.close()


def _exchange_and_save_oauth(pending: dict[str, str], code: str) -> None:
    token_data = urllib.parse.urlencode(
        {
            "code": code,
            "client_id": pending["client_id"],
            "client_secret": pending["client_secret"],
            "redirect_uri": pending["redirect_uri"],
            "grant_type": "authorization_code",
        }
    ).encode("utf-8")
    req = urllib.request.Request(_GOOGLE_TOKEN_URL, data=token_data, method="POST")
    with urllib.request.urlopen(req, timeout=20) as resp:
        tokens = json.loads(resp.read().decode("utf-8"))
    rtok = tokens.get("refresh_token")
    if not rtok:
        raise ValueError("Google did not return a refresh_token.")
    with session_scope() as s:
        save_target_config(
            s,
            {
                "project": pending["project"],
                "instance": pending["instance"],
                "database": pending["database"],
                "auth_mode": "oauth_manual",
                "oauth_client_id": pending["client_id"],
                "oauth_client_secret": pending["client_secret"],
                "oauth_refresh_token": rtok,
            },
            actor="oauth-login",
        )
        audit(
            s,
            None,
            "oauth-login",
            "target_oauth_authorized",
            {"project": pending["project"], "instance": pending["instance"], "database": pending["database"]},
        )


_OAUTH_SUCCESS_HTML = (
    "<html><body style='font-family:sans-serif;padding:32px;background:#0b1020;color:#e6edf7'>"
    "<h2>Google Cloud Spanner Authorized!</h2>"
    "<p>Refresh token saved securely. You can close this window.</p>"
    "<script>if(window.opener){window.opener.postMessage({type:'spanner-oauth-done'},'*');setTimeout(()=>window.close(),800);}</script>"
    "</body></html>"
)


class _ReusableHTTPServer(HTTPServer):
    allow_reuse_address = True


def _start_loopback_listener(state: str, pending: dict[str, str]) -> str:
    """One-shot http://localhost:8085/ (or free port) listener for Google OAuth clients."""
    try:
        server = _ReusableHTTPServer(("0.0.0.0", 8085), BaseHTTPRequestHandler)
    except OSError:
        server = _ReusableHTTPServer(("0.0.0.0", 0), BaseHTTPRequestHandler)
    port = server.server_address[1]
    redirect_uri = f"http://localhost:{port}/"
    pending["redirect_uri"] = redirect_uri

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            err = qs.get("error", [None])[0]
            code = qs.get("code", [None])[0]
            got_state = qs.get("state", [None])[0]
            if err or not code or got_state != state:
                msg = err or "OAuth state mismatch or missing authorization code."
                self.send_response(400)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(f"<html><body style='font-family:sans-serif;padding:24px'><h3>Google OAuth failed</h3><p>{msg}</p></body></html>".encode("utf-8"))
                return
            try:
                _exchange_and_save_oauth(pending, code)
            except Exception as exc:  # noqa: BLE001
                self.send_response(400)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(f"<html><body style='font-family:sans-serif;padding:24px'><h3>OAuth token exchange failed</h3><p>{exc}</p></body></html>".encode("utf-8"))
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(_OAUTH_SUCCESS_HTML.encode("utf-8"))

        def log_message(self, _fmt, *_args):
            return

    server.RequestHandlerClass = _Handler
    server.timeout = 180

    def _serve_once():
        try:
            server.handle_request()
        finally:
            server.server_close()

    threading.Thread(target=_serve_once, daemon=True).start()
    return redirect_uri


@router.post("/target/oauth/start", dependencies=[Depends(require_api_key)])
def start_target_oauth(
    body: TargetConnectionPayload,
    request: Request,
) -> dict[str, Any]:
    cid = (body.oauth_client_id or "").strip()
    csec = (body.oauth_client_secret or "").strip()
    if not cid or not csec:
        raise HTTPException(status_code=400, detail="Enter both OAuth Client ID and OAuth Client Secret first.")
    state = secrets.token_urlsafe(24)
    pending = {
        "client_id": cid,
        "client_secret": csec,
        "project": (body.project or "").strip(),
        "instance": (body.instance or "").strip(),
        "database": (body.database or "").strip(),
        "redirect_uri": "",
    }
    host = (request.url.hostname or "").lower()
    if host in ("127.0.0.1", "localhost"):
        redirect_uri = _start_loopback_listener(state, pending)
    else:
        redirect_uri = f"{str(request.base_url).rstrip('/')}/api/connections/target/oauth/callback"
        pending["redirect_uri"] = redirect_uri
        _PENDING_OAUTH[state] = pending

    params = urllib.parse.urlencode(
        {
            "client_id": cid,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": _SPANNER_SCOPES,
            "access_type": "offline",
            "prompt": "consent",
            "state": state,
        }
    )
    return {"auth_url": f"{_GOOGLE_AUTH_URL}?{params}", "redirect_uri": redirect_uri}


@router.get("/target/oauth/callback", response_class=HTMLResponse)
def finish_target_oauth(
    code: str | None = None,
    state: str | None = None,
    error: str | None = None,
) -> HTMLResponse:
    if error or not code or not state or state not in _PENDING_OAUTH:
        msg = error or "Invalid or expired OAuth state."
        return HTMLResponse(f"<html><body style='font-family:sans-serif;padding:24px'><h3>Google OAuth failed</h3><p>{msg}</p></body></html>", status_code=400)
    pending = _PENDING_OAUTH.pop(state)
    try:
        _exchange_and_save_oauth(pending, code)
    except Exception as exc:  # noqa: BLE001
        return HTMLResponse(f"<html><body style='font-family:sans-serif;padding:24px'><h3>OAuth token exchange failed</h3><p>{exc}</p></body></html>", status_code=400)
    return HTMLResponse(_OAUTH_SUCCESS_HTML)


@router.post("/emulator/init", dependencies=[Depends(require_api_key)])
def init_emulator(db: Session = Depends(get_db)) -> dict[str, Any]:
    cfg = get_effective_target_config(session=db)
    if not cfg.get("emulator_host"):
        raise HTTPException(status_code=400, detail="Spanner emulator host is not configured.")
    import os

    os.environ["SPANNER_EMULATOR_HOST"] = cfg["emulator_host"]
    return ensure_emulator_database(cfg["project"] or "local-project", cfg["instance"], cfg["database"])
