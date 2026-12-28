"""Standalone Performance, Scalability & Cost Benchmark Runner CLI.

Extracts real migration KPIs from the control-plane database (SQLite or PostgreSQL),
runs Read / Write / Mixed OLTP workload benchmarks across concurrency levels, computes
1M -> 10M -> 100M scalability curves & Cloud Spanner TCO economics, and writes both
Markdown and JSON reports.

Usage:
    python scripts/run_benchmark.py --out docs/BENCHMARK_AND_COST_REPORT.md
    python scripts/run_benchmark.py --migration-id <id> --ops 300 --concurrency 1,4,8
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

BACKEND_ROOT = Path(__file__).resolve().parent.parent
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from sqlalchemy import select  # noqa: E402

from app.db import create_all, session_scope  # noqa: E402
from app.models import Migration  # noqa: E402
from app.services.benchmark import (  # noqa: E402
    build_full_benchmark_report,
    render_benchmark_markdown,
    run_workload_benchmark,
)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Thales Migration Performance, Scalability & Cost Benchmark.")
    parser.add_argument("--migration-id", default=None, help="Migration ID (defaults to most recent migration in state DB).")
    parser.add_argument("--ops", type=int, default=300, help="Operations per workload benchmark run.")
    parser.add_argument("--concurrency", default="1,4,8", help="Comma-separated concurrency levels (default: 1,4,8).")
    parser.add_argument("--pu", type=int, default=1000, help="Production Spanner Processing Units for TCO estimate.")
    parser.add_argument("--multi-region", action="store_true", help="Use multi-region Cloud Spanner pricing.")
    parser.add_argument("--out", default="docs/BENCHMARK_AND_COST_REPORT.md", help="Output Markdown report path.")
    parser.add_argument("--json-out", default=None, help="Optional JSON report output path.")
    args = parser.parse_args()

    create_all()
    concurrencies = [int(x.strip()) for x in args.concurrency.split(",") if x.strip()]

    # Run deterministic OLTP read/write/mixed concurrency harness (in-memory Spanner-shaped workload)
    store = {i: {"order_id": i, "customer_id": (i % 150_000) + 1, "amount": 1499.50} for i in range(10_000)}
    wl = run_workload_benchmark(
        read_fn=lambda i: store.get(i % 10_000),
        write_fn=lambda i: store.__setitem__(i % 10_000, {"order_id": i % 10_000, "customer_id": (i % 150_000) + 1, "amount": 1599.00}),
        operations=args.ops,
        concurrency_levels=concurrencies,
        workloads=["read", "write", "mixed"],
    )
    wl["mode"] = "synthetic_oltp_harness"

    with session_scope() as s:
        mig = (
            s.get(Migration, args.migration_id)
            if args.migration_id
            else s.scalar(select(Migration).order_by(Migration.created_at.desc()).limit(1))
        )
        if mig is None:
            raise SystemExit("No migration found in control-plane DB. Run a migration first or pass --migration-id.")
        report = build_full_benchmark_report(
            s,
            mig,
            workload_results=wl,
            processing_units=args.pu,
            multi_region=args.multi_region,
        )

    md = render_benchmark_markdown(report)
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(md, encoding="utf-8")
    print(f"Wrote Markdown benchmark report to {out_path.resolve()} ({len(md):,} chars)")

    if args.json_out:
        jp = Path(args.json_out)
        jp.parent.mkdir(parents=True, exist_ok=True)
        jp.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"Wrote JSON benchmark report to {jp.resolve()}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
