"""Performance, Scalability & Cost Benchmark APIs (PS.pdf pp. 5-6)."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.api.deps import get_actor, get_migration_or_404, require_api_key
from app.connectors.factory import make_target
from app.db import get_db
from app.models import Migration
from app.services.benchmark import (
    build_full_benchmark_report,
    build_scalability_matrix,
    estimate_economics,
    render_benchmark_markdown,
    run_workload_benchmark,
)
from app.services.events import audit, save_artifact

router = APIRouter(tags=["benchmark"])


class BenchmarkRunRequest(BaseModel):
    mode: str = Field(default="synthetic", pattern="^(synthetic|live_target)$")
    operations: int = Field(default=120, ge=10, le=5000)
    concurrency_levels: list[int] = Field(default_factory=lambda: [1, 4, 8])
    workloads: list[str] = Field(default_factory=lambda: ["read", "write", "mixed"])
    processing_units: int = Field(default=1000, ge=100, le=100000)
    multi_region: bool = False


@router.get("/api/benchmark/cost-estimate")
def cost_and_scalability_estimate(
    rows: int = Query(default=3_065_024, ge=1000),
    avg_row_bytes: int = Query(default=680, ge=32, le=65536),
    processing_units: int = Query(default=1000, ge=100, le=100000),
    multi_region: bool = Query(default=False),
    downtime_cost_per_hour_usd: float = Query(default=5000.0, ge=0.0),
    baseline_rows_per_sec_100pu: float = Query(default=900.0, ge=50.0),
) -> dict[str, Any]:
    """Standalone Cloud Spanner scalability & TCO calculator."""
    return {
        "scalability": build_scalability_matrix(
            baseline_rows_per_sec_100pu=baseline_rows_per_sec_100pu,
            avg_row_bytes=avg_row_bytes,
        ),
        "economics": estimate_economics(
            rows=rows,
            avg_row_bytes=avg_row_bytes,
            processing_units=processing_units,
            multi_region=multi_region,
            downtime_cost_per_hour_usd=downtime_cost_per_hour_usd,
        ),
    }


@router.get("/api/migrations/{migration_id}/benchmark/report")
def get_benchmark_report(
    format: str = Query(default="json", pattern="^(json|markdown)$"),
    processing_units: int = Query(default=1000, ge=100, le=100000),
    multi_region: bool = Query(default=False),
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
) -> Any:
    """Return the complete 5-pillar Performance, Scalability & Cost report for a migration."""
    report = build_full_benchmark_report(
        db,
        mig,
        processing_units=processing_units,
        multi_region=multi_region,
    )
    if format == "markdown":
        return PlainTextResponse(render_benchmark_markdown(report), media_type="text/markdown")
    return report


@router.post("/api/migrations/{migration_id}/benchmark/run", dependencies=[Depends(require_api_key)])
def execute_benchmark(
    body: BenchmarkRunRequest | None = None,
    mig: Migration = Depends(get_migration_or_404),
    db: Session = Depends(get_db),
    actor: str = Depends(get_actor),
) -> dict[str, Any]:
    """Execute Read / Write / Mixed OLTP workload benchmarks and persist a benchmark_report artifact."""
    body = body or BenchmarkRunRequest()
    store: dict[int, dict[str, Any]] = {i: {"id": i, "payload": f"row-{i}"} for i in range(1000)}

    if body.mode == "live_target":
        opts = {
            **dict(mig.options or {}),
            "target_instance": mig.target_instance,
            "target_database": mig.target_database,
        }
        target = make_target(opts)
        try:
            tables = sorted(target.list_tables())
            probe_table = tables[0] if tables else None

            def _live_read(_idx: int) -> Any:
                return target.count(probe_table) if probe_table else target.ping()

            # Non-destructive write-path benchmark on live target (read-only ping to avoid mutating migrated data)
            def _live_write(_idx: int) -> Any:
                return target.ping()

            wl = run_workload_benchmark(
                read_fn=_live_read,
                write_fn=_live_write,
                operations=body.operations,
                concurrency_levels=body.concurrency_levels,
                workloads=body.workloads,
            )
            wl["mode"] = "live_target"
            wl["probe_table"] = probe_table
        finally:
            target.close()
    else:
        def _syn_read(idx: int) -> Any:
            return store.get(idx % 1000)

        def _syn_write(idx: int) -> Any:
            store[idx % 1000] = {"id": idx % 1000, "payload": f"updated-{idx}"}
            return True

        wl = run_workload_benchmark(
            read_fn=_syn_read,
            write_fn=_syn_write,
            operations=body.operations,
            concurrency_levels=body.concurrency_levels,
            workloads=body.workloads,
        )
        wl["mode"] = "synthetic"

    report = build_full_benchmark_report(
        db,
        mig,
        workload_results=wl,
        processing_units=body.processing_units,
        multi_region=body.multi_region,
    )
    art = save_artifact(db, mig.id, "benchmark_report", report, status="final")
    audit(db, mig.id, actor, "benchmark_executed", {"mode": body.mode, "operations": body.operations, "version": art.version})
    db.commit()
    return {"version": art.version, "report": report}
