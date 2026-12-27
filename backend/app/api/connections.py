"""Connection configuration, inspection, database discovery & live health test endpoints."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.agents.cdc_agent import check_mysql_cdc_readiness
from app.api.deps import get_actor, require_api_key
from app.config import get_settings
from app.connectors.factory import make_source, make_target
from app.connectors.spanner_client import ensure_emulator_database
from app.db import get_db
from app.services.connection_store import (
    get_effective_target_config,
    get_safe_source_info,
    get_safe_target_info,
    reset_configs,
    save_source_config,
    save_target_config,
)
from app.services.events import audit

router = APIRouter(prefix="/api/connections", tags=["connections"])


class SourceConnectionPayload(BaseModel):
    host: str | None = None
    port: int | None = Field(default=None, ge=1, le=65535)
    user: str | None = None
    password: str | None = None
    database: str | None = None
    ssl_enabled: bool | None = None
    ssl_ca: str | None = None


class TargetConnectionPayload(BaseModel):
    project: str | None = None
    instance: str | None = None
    database: str | None = None
    auth_mode: str | None = None  # adc | service_account_json | credentials_file | emulator
    credentials_path: str | None = None
    credentials_json: str | None = None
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


@router.post("/source/databases", dependencies=[Depends(require_api_key)])
def list_source_databases(body: SourceConnectionPayload | None = None) -> dict[str, Any]:
    opts = body.model_dump(exclude_none=True) if body else {}
    # Allow connecting without a pre-selected database to enumerate schemas
    opts["database"] = ""
    src = make_source(opts)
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
    src = make_source(opts)
    try:
        res = src.ping()
        try:
            res["binlog_position"] = src.binlog_position()
            res["read_only"] = src.is_read_only()
            cdc_check = check_mysql_cdc_readiness(src)
            res["cdc_ready"] = cdc_check["ready"]
            res["cdc_errors"] = cdc_check["errors"]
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


@router.post("/emulator/init", dependencies=[Depends(require_api_key)])
def init_emulator(db: Session = Depends(get_db)) -> dict[str, Any]:
    cfg = get_effective_target_config(session=db)
    if not cfg.get("emulator_host"):
        raise HTTPException(status_code=400, detail="Spanner emulator host is not configured.")
    import os

    os.environ["SPANNER_EMULATOR_HOST"] = cfg["emulator_host"]
    return ensure_emulator_database(cfg["project"] or "local-project", cfg["instance"], cfg["database"])
