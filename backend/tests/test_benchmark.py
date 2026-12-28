"""Tests for the Performance, Scalability & Cost Benchmark Engine and APIs (PS.pdf pp. 5-6)."""
from __future__ import annotations

from app.services.benchmark import (
    build_scalability_matrix,
    estimate_economics,
    percentile,
    run_workload_benchmark,
)


def test_percentile_and_workload_benchmark_harness():
    assert percentile([], 95) == 0.0
    assert percentile([10.0], 99) == 10.0
    assert percentile([1.0, 2.0, 3.0, 4.0, 5.0], 50) == 3.0

    data = {i: i for i in range(100)}
    wl = run_workload_benchmark(
        read_fn=lambda i: data.get(i % 100),
        write_fn=lambda i: data.__setitem__(i % 100, i),
        operations=60,
        concurrency_levels=[1, 4],
        workloads=["read", "write", "mixed"],
    )
    assert len(wl["runs"]) == 6
    for run in wl["runs"]:
        assert run["succeeded"] == 60
        assert run["errors"] == 0
        assert run["tps"] > 0
        assert run["latency_ms"]["p50"] <= run["latency_ms"]["p95"] <= run["latency_ms"]["p99"] <= run["latency_ms"]["max"]


def test_scalability_matrix_and_economics_calculator():
    scal = build_scalability_matrix(baseline_rows_per_sec_100pu=900.0, avg_row_bytes=680)
    assert len(scal["tiers"]) == 4
    # Higher PU tiers must yield higher throughput and shorter durations
    rps_list = [t["fast_bulk_rows_per_sec"] for t in scal["tiers"]]
    assert rps_list == sorted(rps_list)
    assert rps_list[-1] > rps_list[0] * 10

    econ_reg = estimate_economics(rows=3_065_024, processing_units=1000, multi_region=False)
    econ_mr = estimate_economics(rows=3_065_024, processing_units=1000, multi_region=True)
    econ_free = estimate_economics(rows=3_065_024, processing_units=100, free_trial=True)

    assert econ_free["spanner_monthly_usd"]["total"] == 0.0
    assert econ_reg["spanner_monthly_usd"]["total"] > 0.0
    assert econ_mr["spanner_monthly_usd"]["total"] > econ_reg["spanner_monthly_usd"]["total"]
    assert econ_reg["downtime_economics"]["downtime_avoided_usd"] > 0.0


def test_benchmark_api_endpoints_end_to_end(env):
    c = env["client"]

    # Standalone cost & scalability estimator
    est = c.get("/api/benchmark/cost-estimate?rows=10000000&processing_units=2000").json()
    assert est["economics"]["assumptions"]["rows"] == 10_000_000
    assert est["economics"]["assumptions"]["processing_units"] == 2000
    assert len(est["scalability"]["tiers"]) == 4

    # Create and bulk-load a migration, then run benchmark + fetch JSON & Markdown reports
    mid = c.post("/api/migrations", json={"name": "bench-api-test"}).json()["id"]
    assert c.post(f"/api/migrations/{mid}/discover-schema", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/generate-ddl", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/ddl/approve").status_code == 200
    assert c.post(f"/api/migrations/{mid}/deploy-schema", json={"sync": True}).status_code == 200
    assert c.post(f"/api/migrations/{mid}/bulk/start", json={"sync": True, "batch_size": 25}).status_code == 200

    run_res = c.post(
        f"/api/migrations/{mid}/benchmark/run",
        json={"mode": "synthetic", "operations": 40, "concurrency_levels": [1, 4], "workloads": ["read", "mixed"]},
    )
    assert run_res.status_code == 200
    payload = run_res.json()
    assert payload["version"] == 1
    assert payload["report"]["migration_kpis"]["summary"]["total_rows_copied"] == 89
    assert len(payload["report"]["workload_benchmarks"]["runs"]) == 4

    # Fetch JSON and Markdown reports
    rep_json = c.get(f"/api/migrations/{mid}/benchmark/report").json()
    assert rep_json["migration_kpis"]["migration_id"] == mid
    assert rep_json["workload_benchmarks"] is not None

    rep_md = c.get(f"/api/migrations/{mid}/benchmark/report?format=markdown")
    assert rep_md.status_code == 200
    assert "# Performance, Scalability & Cost Benchmark Report" in rep_md.text
    assert "## 5. Economics & TCO" in rep_md.text
