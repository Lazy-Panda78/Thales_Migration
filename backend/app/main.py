"""FastAPI Control Plane entrypoint: REST APIs, SSE stream, OpenAPI docs, and built-in live dashboard."""
from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from app.api import benchmark, bulk, cdc, connections, cutover, migrations, realtime, schema, validation
from app.config import get_settings
from app.db import create_all, session_scope
from app.orchestration.jobs import dispatch_if_inline, reclaim_stale_inline_jobs

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)

STATIC_DIR = Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    create_all()
    if get_settings().execution_mode == "inline":
        try:
            with session_scope() as s:
                resume_ids = reclaim_stale_inline_jobs(s, on_startup=True)
            for jid in resume_ids:
                dispatch_if_inline(jid)
        except Exception as exc:  # noqa: BLE001
            logging.getLogger("migration").warning("Startup inline job recovery skipped: %s", exc)
    yield


def create_app() -> FastAPI:
    cfg = get_settings()
    app = FastAPI(
        title=cfg.app_name,
        version="1.0.0",
        description=(
            "Rule-based, agent-orchestrated control plane for migrating MySQL workloads to Google Cloud Spanner. "
            "Includes Schema Discovery, Compatibility Assessment, DDL Transformation & Deployment, Parallel Bulk "
            "Migration with Checkpoints, Multi-Level Data Validation (Counts, Aggregates, Chunked Hashes, Samples, FK), "
            "Read-Only CDC Status/Lag Monitoring, and Cutover/Rollback Coordination."
        ),
        lifespan=lifespan,
    )

    origins = [o.strip() for o in cfg.cors_origins.split(",") if o.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins or ["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(connections.router)
    app.include_router(migrations.router)
    app.include_router(schema.router)
    app.include_router(bulk.router)
    app.include_router(cdc.router)
    app.include_router(validation.router)
    app.include_router(cutover.router)
    app.include_router(benchmark.router)
    app.include_router(realtime.router)

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/health", tags=["system"])
    def health():
        return {"status": "ok", "service": cfg.app_name, "execution_mode": cfg.execution_mode}

    @app.get("/", include_in_schema=False)
    def root():
        if (STATIC_DIR / "index.html").exists():
            return FileResponse(
                STATIC_DIR / "index.html",
                headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
            )
        return RedirectResponse("/docs")

    return app


app = create_app()
