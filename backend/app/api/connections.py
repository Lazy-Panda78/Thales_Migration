"""Connection inspection & health test endpoints (never expose stored secrets)."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from app.api.deps import require_api_key
from app.config import get_settings
from app.connectors.factory import make_source, make_target
from app.connectors.spanner_client import ensure_emulator_database

router = APIRouter(prefix="/api/connections", tags=["connections"])


class SourceTestRequest(BaseModel):
    database: str | None = None


class TargetTestRequest(BaseModel):
    database: str | None = None


@router.get("/info")
def connection_info() -> dict[str, Any]:
    s = get_settings()
    return {
        "source": {
            "engine": "mysql",
            "dsn": s.mysql_dsn_safe(),
            "host": s.mysql_host,
            "port": s.mysql_port,
            "database": s.mysql_database,
            "tls": bool(s.mysql_ssl_ca),
        },
        "target": {
            "engine": "cloud_spanner",
            "path": s.spanner_path_safe(),
            "project": s.spanner_project,
            "instance": s.spanner_instance,
            "database": s.spanner_database,
            "emulator": bool(s.spanner_emulator_host),
        },
        "state_store": {
            "backend": "postgresql" if s.state_db_url.startswith("postgresql") else "sqlite",
            "execution_mode": s.execution_mode,
        },
    }


@router.post("/source/test", dependencies=[Depends(require_api_key)])
def test_source(body: SourceTestRequest | None = None) -> dict[str, Any]:
    opts = {"source_database": body.database} if body and body.database else {}
    src = make_source(opts)
    try:
        res = src.ping()
        try:
            res["binlog_position"] = src.binlog_position()
            res["read_only"] = src.is_read_only()
        except Exception:  # noqa: BLE001
            pass
        return res
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        src.close()


@router.post("/target/test", dependencies=[Depends(require_api_key)])
def test_target(body: TargetTestRequest | None = None) -> dict[str, Any]:
    opts = {"target_database": body.database} if body and body.database else {}
    tgt = make_target(opts)
    try:
        return tgt.ping()
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        tgt.close()


@router.post("/emulator/init", dependencies=[Depends(require_api_key)])
def init_emulator() -> dict[str, Any]:
    s = get_settings()
    if not s.spanner_emulator_host:
        raise HTTPException(status_code=400, detail="SPANNER_EMULATOR_HOST is not configured.")
    return ensure_emulator_database(s.spanner_project or "local-project", s.spanner_instance, s.spanner_database)
