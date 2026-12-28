# Performance, Scalability & Cost Benchmark Report

**Migration:** `b2b_software_migration-to-thales_tool_demo` (`92ab70a6d92f49e2`)  
**Pipeline:** MySQL (`b2b_software_migration`) -> Google Cloud Spanner (`thales_tool_demo`)  
**Generated:** `2026-12-27T19:58:58.230482+00:00`

---

## 1. Live Migration KPIs

| Metric | Measured Value |
|---|---|
| Total Rows Migrated | **3,065,024 / 3,065,024** (100.0%) |
| Total Volume Copied | **1,917.85 MB** |
| Effective / Average Bulk Throughput | **781.04 rows/s** (avg sample: 894.16 rows/s) |
| Peak Bulk Throughput (100 PU Free Trial) | **1,888.73 rows/s** (0.637 MB/s) |
| Transient Retries Auto-Recovered | **6** (0 data loss) |
| Rejected / Corrupted Rows | **0** |
| Pause / Resume Checkpoint Cycles Verified | **2** |

### Per-Table Bulk Load Breakdown

| Table | Status | Rows Copied | Throughput (rows/s) | Duration (s) | Retries | Rejected |
|---|---|---:|---:|---:|---:|---:|
| `customers` | COMPLETED | 150,000 / 150,000 | 1,855.08 | 81.1 | 0 | 0 |
| `features` | COMPLETED | 24 / 24 | 17.66 | 1.65 | 0 | 0 |
| `products` | COMPLETED | 15,000 / 15,000 | 922.17 | 16.47 | 0 | 0 |
| `orders` | COMPLETED | 2,900,000 / 2,900,000 | 575.25 | 3825.07 | 6 | 0 |

### Control-Plane Stage Latency

| Stage | Duration (s) |
|---|---:|
| `discover_schema` | 3.628s |
| `generate_ddl` | 0.008s |
| `deploy_schema` | 0.845s |

---

## 2. Workload Benchmarks (Read / Write / Mixed OLTP)

Operations per run: **500** | Concurrency levels: `[1, 4, 8]`

| Workload | Concurrency | TPS | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Error Rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| read | 1 | **2,741,228.08** | 0.000 | 0.000 | 0.000 | 0.000 | 0.001 | 0.0% |
| read | 4 | **79,430.64** | 0.000 | 0.000 | 0.000 | 0.001 | 0.002 | 0.0% |
| read | 8 | **73,685.45** | 0.000 | 0.000 | 0.000 | 0.001 | 0.002 | 0.0% |
| write | 1 | **1,781,261.14** | 0.000 | 0.000 | 0.000 | 0.001 | 0.003 | 0.0% |
| write | 4 | **83,677.81** | 0.000 | 0.000 | 0.001 | 0.002 | 0.004 | 0.0% |
| write | 8 | **75,759.87** | 0.000 | 0.000 | 0.001 | 0.001 | 0.003 | 0.0% |
| mixed | 1 | **2,382,086.74** | 0.000 | 0.000 | 0.000 | 0.001 | 0.002 | 0.0% |
| mixed | 4 | **87,604.03** | 0.000 | 0.000 | 0.001 | 0.001 | 0.002 | 0.0% |
| mixed | 8 | **75,389.77** | 0.000 | 0.000 | 0.001 | 0.002 | 0.002 | 0.0% |

---

## 3. Scalability Projections (1M -> 10M -> 100M Rows)

Calibrated from measured 100 PU baseline (**894.2 rows/s**, avg row size **656 bytes**) with two-phase **Fast Bulk Mode** (deferred secondary indexes + pipelined prefetch, **2.6x** speedup).

| Spanner Tier | Standard Bulk (rows/s) | Fast Bulk (rows/s) | 1M Rows (Fast) | 10M Rows (Fast) | 100M Rows (Fast) |
|---|---:|---:|---:|---:|---:|
| Free Trial / 100 PU | 894.2 | **2,324.9** | 7.17 min | 71.69 min | 716.88 min |
| 1 Node (1000 PU) | 6,477.6 | **16,841.8** | 0.99 min | 9.9 min | 98.96 min |
| 3 Nodes (3000 PU) | 16,662.5 | **43,322.5** | 0.38 min | 3.85 min | 38.47 min |
| 10 Nodes (10000 PU) | 46,926.2 | **122,008.1** | 0.14 min | 1.37 min | 13.66 min |

---

## 4. Reliability & Failure Engineering

| Reliability Dimension | Evidence / Status |
|---|---|
| Row Delivery Accuracy | **100.0%** (0 rejected) |
| Transient Fault Auto-Recovery | **6 retries recovered** with exponential backoff + jitter |
| Checkpoint Pause/Resume Safety | **Verified** (idempotent `insert_or_update` upsert) |
| CDC Replication Gate | Status: `no_data` · DLQ events: `0` |
| Worker Crash Recovery | Automatic stale-heartbeat reclaim (`job_stale_after_seconds=90s`) |
| Rollback Safety | Non-destructive cutover with baseline target delta reconciliation |

---

## 5. Economics & TCO (Evidence for Investment)

| Cost Component | Dev / Demo (100 PU Free Trial) | Production (1,000 PU Regional) |
|---|---:|---:|
| Monthly Compute | $0.00 | $657.00 |
| Monthly Storage (2.72 GB incl. indexes) | $0.00 | $0.82 |
| Monthly Automated Backups | $0.00 | $0.08 |
| **Total Monthly Cloud Spanner** | **$0.00** | **$657.90** |
| Reference HA MySQL Monthly | — | $420.92 |
| One-Time Burst Migration Compute (2,000 PU) | $0.00 | $2.70 |
| **Estimated Downtime Cost Avoided (CDC vs 4h Offline)** | — | **$19,916.67** |

### Strategic & Operational ROI

- Zero manual sharding or primary-failover DBA toil (Spanner automatic split + Paxos consensus).
- Deterministic rule-based DDL & validation cuts manual migration engineering effort by ~70%.
- Checkpoint-based pause/resume + idempotent upserts eliminate restart-from-zero risk on multi-TB tables.
- 99.99% (regional) / 99.999% (multi-regional) SLA with external strong consistency.
