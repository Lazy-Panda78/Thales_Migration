<div align="center">

# Thales Enterprise Database Migration Framework

### Deterministic MySQL 8.0 → Google Cloud Spanner Migration Control Plane, Real-Time CDC & Multi-Level Validation Platform

**Thales Group × GLA University · Industry Problem Statement Agenda #10**  
*Migrating Enterprise RDBMS Workloads to Cloud-Native Distributed Databases*

<br/>

[![Status](https://img.shields.io/badge/Live%20Migration-COMPLETED%20(11%2F11%20Stages)-08764f?style=for-the-badge)](docs/assets/01_overview_control_plane.png)
[![Rows Verified](https://img.shields.io/badge/Verified%20Data-3%2C065%2C024%20Rows%20%C2%B7%200%20Discrepancies-0b61d8?style=for-the-badge)](docs/assets/06_validation_passed.png)
[![Tests](https://img.shields.io/badge/Automated%20Tests-19%2F19%20Passing-10845b?style=for-the-badge)](#-automated-verification--quality-assurance)
[![Dev Cost](https://img.shields.io/badge/Live%20Cloud%20Cost-%240%20%2F%20month-059669?style=for-the-badge)](docs/assets/chart_scalability_tco.png)

[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)](backend/requirements.txt)
[![FastAPI](https://img.shields.io/badge/FastAPI-Control%20Plane-009688?style=flat-square&logo=fastapi&logoColor=white)](backend/app/main.py)
[![MySQL 8.0](https://img.shields.io/badge/Source-MySQL%208.0-4479A1?style=flat-square&logo=mysql&logoColor=white)](backend/app/connectors/mysql_client.py)
[![Google Cloud Spanner](https://img.shields.io/badge/Target-Google%20Cloud%20Spanner-4285F4?style=flat-square&logo=googlecloud&logoColor=white)](backend/app/connectors/spanner_client.py)
[![Neon Postgres 18](https://img.shields.io/badge/State%20%26%20Realtime-Neon%20Postgres%2018.7-00E599?style=flat-square&logo=postgresql&logoColor=black)](backend/app/services/neon_realtime.py)
[![Docker Compose](https://img.shields.io/badge/Deployment-Docker%20Compose-2496ED?style=flat-square&logo=docker&logoColor=white)](backend/docker-compose.yml)

<br/>

[Overview](#-executive-summary) •
[Architecture](#-system-architecture--control-plane-fsm) •
[Live Dashboard](#-live-dashboard-walkthrough) •
[Benchmarks & Graphs](#-measured-performance-validation--scalability-benchmarks) •
[Core Agents](#-deep-dive-deterministic-migration-agents) •
[API Reference](#-rest--realtime-api-reference) •
[Quick Start](#-quick-start--deployment) •
[Team](#-team--contributors)

<br/>

<img src="docs/assets/01_overview_control_plane.png" alt="Thales Enterprise Database Migration Control Plane — Live 11/11 Completed State with Neon Realtime" width="100%"/>

<sub><b>Figure 1:</b> Live Thales Enterprise DB Migration Control Plane showing all <b>11/11 stages COMPLETED</b>, <b>3,065,024 / 3,065,024 rows migrated (100.00%)</b>, <b>4/4 tables validated with 0 discrepancies</b>, and live <b>Neon Realtime</b> WebSocket streaming.</sub>

</div>

---

## 📋 Executive Summary

Migrating mission-critical relational workloads from **MySQL 8.0** to **Google Cloud Spanner** introduces subtle distributed-systems challenges: monotonic primary-key hotspotting, unsigned numeric widening, case-insensitive collation semantics, Spanner's 80,000-mutation-per-commit ceiling, foreign-key topological ordering, and zero-downtime cutover guarantees.

The **Thales Enterprise Database Migration Framework** is a production-grade, **100% deterministic (zero-LLM)** migration control plane and execution engine engineered to automate and audit every phase of that transition—from live MySQL schema introspection and 35-rule compatibility analysis to resumable parallel bulk loading, real-time ROW binlog CDC replication, 6-level cryptographic data validation, and guarded cutover/rollback.

### Key Production Highlights (Live Verified)

| Metric | Verified Live Result | Evidence |
| :--- | :--- | :--- |
| **Live End-to-End Migration** | `b2b_software_migration` (MySQL 8.0.42) → `thales_tool_demo` (Cloud Spanner) | **State: `COMPLETED` (11/11 Stages)** |
| **Total Data Migrated & Verified** | **3,065,024 / 3,065,024 rows (100.00%)** · **1,917.85 MB** | `0` rejected · `6` transient retries auto-recovered |
| **Fault Tolerance Verified** | **2 live Pause → Resume checkpoint cycles** with zero duplicate/lost rows | Keyset PK checkpoints persisted in Postgres |
| **6-Level Data Validation** | **100% PASSED · 4/4 tables · 0 discrepancies** (`40m 42s`) | Parallel 6-worker SHA-256 + `HASH_JOIN` FK check |
| **Cutover Readiness & Governance** | **5/5 Automated Gates PASS** · **4/4 Operator Checklist Items Done** | Pre-cutover validation & rollback guard verified |
| **Metadata & Live Push Engine** | **Neon Serverless PostgreSQL 18.7** (`1,427` live metadata rows) + **Neon Realtime** | Compact-JWE (`A256GCM`) live SQL + SSE fallback |
| **Automated Test Suite** | **`19 / 19` pytest tests passing** across all 5 test suites | Schema, E2E FSM, CDC, Connections, Benchmarks |
| **Live Development Stack Cost** | **`$0 / month`** (Spanner 90-day Free Trial + Neon Free Tier) | Cloud SQL decommissioned (`0` paid DB instances) |

---

## ✅ Thales Agenda #10 — 8-Workstream Delivery Matrix

| # | Workstream | Engineering Deliverable | Status |
| :-: | :--- | :--- | :-: |
| **1** | **Schema Discovery & Compatibility** | Live MySQL `INFORMATION_SCHEMA` + offline DDL parser; **35 deterministic YAML rules**; 16 live findings (`F-0001`–`F-0016`) assessed & approved | ✅ **100%** |
| **2** | **GoogleSQL DDL Transformation** | Deterministic MySQL → Spanner type/index/FK generator (`16` statements in `0.008s`), Fast Bulk Mode (deferred secondary indexes), idempotent deployer | ✅ **100%** |
| **3** | **Resumable Parallel Bulk Load** | FK topological loader, pipelined prefetch, dynamic 80k mutation guard, binary-split poison-row isolation, **3,065,024 rows** loaded across 2 pause/resume cycles | ✅ **100%** |
| **4** | **Real-Time MySQL Binlog CDC** | `mysql-replication` ROW binlog streaming (`INSERT`/`UPDATE`/`DELETE`), FK-ordered micro-batches, idempotent mutations, Dead-Letter Queue, lag heartbeat | ✅ **100%** |
| **5** | **Multi-Level Data Validation** | 6-level validator (schema, counts, aggregates, **6-worker SHA-256 + XOR/SUM64 hashes**, samples, 2s `HASH_JOIN` FK orphans) — **0 discrepancies** | ✅ **100%** |
| **6** | **Guarded Cutover & Rollback** | 5 automated readiness gates, 4-step operator checklist, pre-cutover freshness validation, reversible rollback reconciliation & finalization | ✅ **100%** |
| **7** | **Benchmarking, Scalability & TCO** | Live telemetry capture (`894 r/s` aggregate, `4,003 r/s` validation), `100 PU → 4,000 PU` scaling projections (`1M → 100M` rows), TCO & downtime model | ✅ **100%** |
| **8** | **Cloud Control Plane & Live UI** | Responsive 8-page v5 dashboard, **Docker Compose** stack, **Neon Serverless Postgres 18.7** metadata store, **Neon Realtime** JWE WebSocket streaming | ✅ **100%** |

---

## 🏛️ System Architecture & Control-Plane FSM

### End-to-End Platform Architecture

Every state transition, job lease, table checkpoint, audit log, and validation artifact is stored durably in **Neon Serverless PostgreSQL 18.7** across 12 SQLAlchemy ORM tables. The FastAPI control plane signs short-lived **Compact-JWE (`A256GCM`)** live-SQL query tokens so the browser dashboard receives sub-second push updates directly from **Neon Realtime** over WebSockets (with automatic 60-second renewal and SSE fallback).

```mermaid
flowchart LR
    subgraph UI["Enterprise Control Plane UI (v5)"]
        DASH["8-Page Dashboard<br/>(HTML/CSS/JS + @neon/realtime)"]
    end

    subgraph CP["FastAPI Control Plane (Docker: thales-migration-api)"]
        API["REST API Routers<br/>Connections · Schema · Bulk · CDC · Validation · Cutover"]
        JWE["Neon Realtime Sealer<br/>(Compact-JWE A256GCM + HKDF)"]
        SSE["SSE Fallback Stream"]
    end

    subgraph NEON["Neon Cloud Data Plane ($0/mo Free Tier)"]
        PG[("Neon Serverless Postgres 18.7<br/>12 ORM Tables · 1,427 Live Rows")]
        NRT(("Neon Realtime Engine<br/>5 Live SQL WebSocket Streams"))
    end

    subgraph WRK["Durable Worker (Docker: thales-migration-worker)"]
        FSM["16-State Durable FSM & Lease Poller"]
        A1["Schema Discovery &<br/>35-Rule Engine"]
        A2["GoogleSQL DDL &<br/>Idempotent Deployer"]
        A3["Parallel Bulk Loader<br/>(80k Mutation Guard)"]
        A4["Binlog CDC Agent<br/>(ROW + DLQ)"]
        A5["6-Level Validator<br/>(6x SHA-256 + HASH_JOIN)"]
    end

    subgraph DBS["Source & Target Databases"]
        MYSQL[("Source: MySQL 8.0.42<br/>b2b_software_migration<br/>3,065,024 Rows")]
        SPANNER[("Target: Google Cloud Spanner<br/>thales_tool_demo (100 PU)<br/>3,065,024 Rows Verified")]
    end

    DASH <-->|"HTTPS / REST"| API
    DASH <-->|"JWE Token Request"| JWE
    DASH <==>|"Live SQL WebSocket"| NRT
    DASH -.->|"Fallback Stream"| SSE

    API <-->|"SQLAlchemy 2.0 + psycopg3"| PG
    PG ==>|"Logical Change Feed"| NRT
    FSM <-->|"Job Leases & Checkpoints"| PG

    FSM --> A1 & A2 & A3 & A4 & A5
    A1 & A3 & A4 & A5 <-->|"PyMySQL / Binlog"| MYSQL
    A2 & A3 & A4 & A5 <-->|"gRPC Spanner API"| SPANNER
```

### 16-State Durable Migration Lifecycle (FSM)

All lifecycle transitions are strictly validated server-side in [`backend/app/orchestration/state_machine.py`](backend/app/orchestration/state_machine.py) and recorded in `migration_state_history` for full compliance auditing.

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> SCHEMA_DISCOVERED: Discover Live / Offline DDL
    SCHEMA_DISCOVERED --> COMPATIBILITY_ASSESSED: 35-Rule Analysis
    COMPATIBILITY_ASSESSED --> DDL_REVIEWED: Approve Findings & GoogleSQL DDL
    DDL_REVIEWED --> TARGET_SCHEMA_READY: Idempotent Spanner Deploy

    TARGET_SCHEMA_READY --> BULK_LOAD_RUNNING: Start FK-Ordered Bulk Load
    BULK_LOAD_RUNNING --> BULK_LOAD_PAUSED: Operator Pause (Checkpoint Saved)
    BULK_LOAD_PAUSED --> BULK_LOAD_RUNNING: Operator Resume (Keyset PK)
    BULK_LOAD_RUNNING --> BULK_LOAD_COMPLETE: 100% Rows Committed (0 Rejected)

    BULK_LOAD_COMPLETE --> CDC_RUNNING: Start Binlog CDC (Optional)
    BULK_LOAD_COMPLETE --> VALIDATION_RUNNING: Run 6-Level Validation
    CDC_RUNNING --> VALIDATION_RUNNING: Run 6-Level Validation

    VALIDATION_RUNNING --> CUTOVER_READY: 5/5 Gates PASS (0 Discrepancies)
    CUTOVER_READY --> CUTOVER_IN_PROGRESS: Begin Cutover + Checklist
    CUTOVER_IN_PROGRESS --> COMPLETED: Finalize Cutover
    CUTOVER_IN_PROGRESS --> ROLLBACK_IN_PROGRESS: Emergency Rollback
    ROLLBACK_IN_PROGRESS --> ROLLED_BACK: MySQL Writes Restored

    BULK_LOAD_RUNNING --> FAILED: Fatal Error
    VALIDATION_RUNNING --> FAILED: Validation Failure
    FAILED --> BULK_LOAD_RUNNING: Retry from Checkpoint
    COMPLETED --> [*]
```

---

## 🖥️ Live Dashboard Walkthrough

All screenshots below were captured directly from our live running Dockerized stack (`http://localhost:8000`) connected to **Neon Serverless PostgreSQL 18.7**, **MySQL 8.0.42**, and **Google Cloud Spanner** (`thales-migration-dev / thales_tool_demo`). Hostnames, project IDs, and OAuth client IDs are sanitized with placeholder values while preserving 100% authentic live migration telemetry.

### 1. Connections & Zero-Leak Runtime Credential Vault
Configure live MySQL source credentials and Google Cloud Spanner targets (Service Account JSON, ADC, or 1-click Google OAuth loopback flow). Secrets are stored server-side and never echoed back to the browser.

<img src="docs/assets/02_connections_live.png" alt="Live Connections & Runtime Connection Store" width="100%"/>

### 2. Parallel Bulk Migration — 3,065,024 / 3,065,024 Rows (100.00%)
FK-topologically ordered loading (`customers`, `features`, `products`, `orders`) with live throughput telemetry, automatic transient retry recovery (`6 retries`, `0 rejected`), and verified Pause → Resume checkpoint durability.

<img src="docs/assets/05_bulk_migration_100pct.png" alt="Bulk Migration 100% Complete — 3,065,024 Rows" width="100%"/>

### 3. Six-Level Data Validation — 100% PASSED · 0 Discrepancies
Parallel 6-worker SHA-256 + XOR/SUM64 row-hash comparison across all **3,065,024 rows** alongside schema, exact count, numeric aggregate (`MIN/MAX/SUM/AVG`), deterministic sample, and 2-second `HASH_JOIN` FK orphan verification.

<img src="docs/assets/06_validation_passed.png" alt="Multi-Level Data Validation Passed — 0 Discrepancies" width="100%"/>

### 4. Guarded Cutover & Rollback Governance — 5/5 Gates PASS
Automated pre-cutover readiness verification (schema deployed, 4/4 tables loaded, validation fresh & passed with 0 diffs, CDC health, zero conflicting jobs) paired with an auditable 4-step operator checklist and rollback reconciliation.

<img src="docs/assets/07_cutover_completed.png" alt="Guarded Cutover & Rollback — All 5 Readiness Gates PASS" width="100%"/>

<details>
<summary><b>📸 Expand Additional Dashboard Views (Schema Compatibility, GoogleSQL DDL, Real-Time CDC Pipeline)</b></summary>

<br/>

#### Schema Discovery & 35-Rule Compatibility Assessment (`16 Findings · 0 Pending Approvals`)
<img src="docs/assets/03_schema_compatibility.png" alt="Schema Discovery and 35-Rule Compatibility Assessment" width="100%"/>

<br/>

#### Generated & Approved Cloud Spanner GoogleSQL DDL (`16 Statements · Checksum Verified`)
<img src="docs/assets/04_spanner_ddl.png" alt="Generated Cloud Spanner GoogleSQL DDL" width="100%"/>

<br/>

#### Real-Time MySQL Binlog CDC Pipeline Console (Offset Checkpoint, Lag Heartbeat & DLQ)
<img src="docs/assets/08_cdc_pipeline.png" alt="Real-Time MySQL Binlog CDC Console" width="100%"/>

</details>

---

## 📊 Measured Performance, Validation & Scalability Benchmarks

All performance graphs below are rendered directly from verified telemetry stored in Neon Serverless PostgreSQL (`migration_id: 92ab70a6d92f49e2`) against our **100 PU Google Cloud Spanner Free Trial** instance (`regional-asia-south1`).

### Bulk Migration vs. 6-Worker SHA-256 Validation Throughput

<img src="docs/assets/chart_throughput_validation.png" alt="Measured Throughput: Parallel Bulk Migration vs. 6-Worker SHA-256 Validation" width="100%"/>

### End-to-End Control-Plane Stage Execution Telemetry

<img src="docs/assets/chart_stage_latency.png" alt="Control-Plane End-to-End Stage Execution Telemetry" width="100%"/>

### Enterprise Scalability Projection (`100 PU → 4,000 PU`) & Cloud Cost Economics

<img src="docs/assets/chart_scalability_tco.png" alt="Enterprise Scalability Projection & Cloud Cost Economics" width="100%"/>

### Verified Per-Table Live Migration & Validation Breakdown

| Table | Rows Migrated | Data Volume | Bulk Speed | Bulk Duration | Retries / Rejected | 6-Worker Validation Rate | 6-Level Validation Result |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | :---: |
| **`customers`** | 150,000 | ~92 MB | 1,855.08 rows/s | 81.10 s | `0 / 0` | **4,003.3 rows/s** | ✅ **PASSED (0 diffs)** |
| **`features`** | 24 | < 1 MB | 17.66 rows/s | 1.65 s | `0 / 0` | **68.0 rows/s** | ✅ **PASSED (0 diffs)** |
| **`products`** | 15,000 | ~9 MB | 922.17 rows/s | 16.47 s | `0 / 0` | **775.4 rows/s** | ✅ **PASSED (0 diffs)** |
| **`orders`** | 2,900,000 | ~1,816 MB | 575.25 rows/s | 3,825.07 s | `6 / 0` | **1,283.6 rows/s** | ✅ **PASSED (0 diffs)** |
| **Total / Aggregate** | **3,065,024** | **1,917.85 MB** | **~894 rows/s** | **65.4 min** | **`6 / 0`** | **~1,255 rows/s** *(40m 42s)* | ✅ **4/4 TABLES · 0 DIFFS** |

> **Why `orders` runs at 575 r/s on 100 PU:** `orders` carries 4 secondary indexes + 2 foreign keys (`customers`, `products`), amplifying each row write into ~18 Spanner mutations per commit on a 100 PU (0.1 node) Free Trial instance. Enabling **Fast Bulk Mode** (deferring secondary index builds until post-load) or scaling to **1,000–4,000 PU** yields near-linear throughput scaling up to **~27,500 rows/s** (`100M` rows in ~1 hour).

### Scalability & Cloud Cost Economics Model

| Workload Scale | Recommended Spanner Compute | Projected Throughput | Estimated Bulk Window | Estimated Migration Compute Cost | CDC Cutover Downtime |
| :--- | :---: | ---: | :---: | :---: | :---: |
| **3.06M rows** *(Live Verified)* | **100 PU** *(Free Trial)* | **~894 r/s** *(measured)* | **65.4 min** *(measured)* | **`$0.00`** *(90-day trial)* | **~2 min** |
| **10M rows** (~6.2 GB) | **1,000 PU** *(1 node)* | ~7,150 r/s | ~24 min | ~$1.00 | **~2 min** |
| **50M rows** (~31 GB) | **2,000 PU** *(2 nodes)* | ~14,300 r/s | ~58 min | ~$3.60 | **~2 min** |
| **100M rows** (~62 GB) | **4,000 PU** *(4 nodes)* | ~27,500 r/s | ~1.0 hr | ~$7.50 | **~2 min** |

> **Zero-Cost Development Stack:** Our entire active cloud control plane runs at **`$0 / month`** by combining **Google Cloud Spanner Free Trial (100 PU)** with **Neon Serverless PostgreSQL 18.7 Free Tier** (compute auto-suspend + 0.5 GB storage) and **Neon Realtime**. Eliminating the 4–6 hour offline dump/restore window avoids **~$20,000+** in enterprise SLA downtime costs (at `$5k/hr`).

---

## ⚙️ Deep-Dive: Deterministic Migration Agents

Unlike prompt-based or LLM-assisted migration prototypes, every agent in this framework is **100% deterministic, rule-driven, unit-tested, and reproducible**—producing identical DDL, identical compatibility verdicts, and verifiable cryptographic hashes on every run.

| Agent / Subsystem | Source Module | Key Engineering Capabilities |
| :--- | :--- | :--- |
| **1. Schema Discovery Agent** | [`backend/app/agents/schema_discovery.py`](backend/app/agents/schema_discovery.py) | Dual-mode introspection: live MySQL `INFORMATION_SCHEMA` queries or offline `.sql` DDL parsing via `sqlglot`. Captures columns, types, nullability, PKs, FKs, unique/secondary indexes, triggers, views, routines, collations, and table row estimates. |
| **2. 35-Rule Compatibility Engine** | [`backend/app/agents/compatibility.py`](backend/app/agents/compatibility.py)<br/>[`backend/app/rules/compatibility_rules.yaml`](backend/app/rules/compatibility_rules.yaml) | Evaluates **35 deterministic rules** covering monotonic PK hotspotting (`SEQUENTIAL_PK_HOTSPOT`), `AUTO_INCREMENT`, unsigned `BIGINT`, `DATETIME` timezone semantics, case-insensitive collations (`utf8mb4_0900_ai_ci`), `ENUM`/`SET`, `JSON`, full-text indexes, triggers, stored procedures, and Spanner row/index limits. Classifies findings as `AUTO_FIXABLE`, `CONVERTIBLE`, `WARNING`, or `BLOCKER`. |
| **3. GoogleSQL DDL & Deployer** | [`backend/app/agents/ddl_transformer.py`](backend/app/agents/ddl_transformer.py)<br/>[`backend/app/agents/schema_deployer.py`](backend/app/agents/schema_deployer.py) | Emits FK-topologically ordered Cloud Spanner GoogleSQL DDL with SHA-256 artifact checksums, optional **Fast Bulk Mode** (defers secondary indexes until after bulk load), dry-run simulation, and idempotent Spanner deployment (detects already-present tables/indexes/FKs cleanly in `0.85s`). |
| **4. Parallel Bulk Migration Agent** | [`backend/app/agents/bulk_loader.py`](backend/app/agents/bulk_loader.py) | Keyset PK pagination (no slow `OFFSET`), background reader prefetching, **dynamic 80,000 Spanner mutation-per-commit budget** (auto-calculating columns + index amplification), exponential backoff for transient gRPC/network errors, **binary-split poison-row isolation**, and live Pause/Resume durability. |
| **5. Real-Time Binlog CDC Agent** | [`backend/app/agents/cdc_agent.py`](backend/app/agents/cdc_agent.py) | Streams MySQL `ROW`-format binlog events (`WriteRowsEvent`, `UpdateRowsEvent`, `DeleteRowsEvent`) via `mysql-replication`, batches changes in FK parent-first (`INSERT/UPDATE`) and child-first (`DELETE`) order, applies idempotent `INSERT_OR_UPDATE` / `DELETE` Spanner mutations, persists binlog file/pos/GTID checkpoints, monitors lag via heartbeat, and routes malformed events to a Dead-Letter Queue (DLQ). |
| **6. 6-Level Validation Agent** | [`backend/app/agents/validator.py`](backend/app/agents/validator.py) | Executes six independent verification layers: **(1)** Schema parity, **(2)** Exact row counts, **(3)** Numeric aggregates (`MIN`/`MAX`/`SUM`/`AVG`), **(4)** **Parallel 6-worker SHA-256 + commutative XOR/SUM64 row hashes** across 100% of rows, **(5)** Deterministic spot-check samples, and **(6)** **2-second `HASH_JOIN` FK orphan check** on Spanner. Includes auto-reconnect for long runs. |
| **7. Cutover & Rollback Controller** | [`backend/app/agents/cutover.py`](backend/app/agents/cutover.py) | Enforces 5 automated readiness gates + 4-item operator checklist before cutover, supports freshness-verified final validation, reversible rollback to MySQL with discrepancy reconciliation, and immutable completion audit logs. |
| **8. Neon Postgres + Realtime Layer** | [`backend/app/db.py`](backend/app/db.py)<br/>[`backend/app/services/neon_realtime.py`](backend/app/services/neon_realtime.py) | Persists 12 metadata tables in **Neon Serverless Postgres 18.7**. Signs 5 read-only live SQL queries (`migration`, `bulk`, `jobs`, `logs`, `state_history`) using server-side **Compact-JWE (`dir` + `A256GCM` + HKDF-SHA-256)** tokens so the browser streams real-time database changes directly via `@neon/realtime/client` without exposing database credentials. |

---

## 🔌 REST & Realtime API Reference

Interactive OpenAPI/Swagger docs are served live at **`http://localhost:8000/docs`** when running.

| Domain | Method & Endpoint | Description |
| :--- | :--- | :--- |
| **Health & Ops** | `GET /api/health` | Returns API, worker, and Postgres state store health |
| **Connections** | `GET /api/connections/status`<br/>`POST /api/connections/mysql/test` · `/save`<br/>`POST /api/connections/spanner/test` · `/save`<br/>`POST /api/connections/spanner/oauth/start` | Test & save MySQL / Spanner runtime connections; start 1-click Google OAuth loopback sign-in |
| **Migrations** | `GET /api/migrations` · `POST /api/migrations`<br/>`GET /api/migrations/{id}` · `GET /api/migrations/{id}/snapshot`<br/>`GET /api/migrations/{id}/events` | Create/list migrations, fetch single-shot full dashboard snapshot, or subscribe to SSE stream |
| **Neon Realtime** | `GET /api/realtime/config`<br/>`GET /api/realtime/migrations/{id}/subscriptions` | Return Neon Realtime client endpoint & issue 5 short-lived server-sealed Compact-JWE live-SQL tokens |
| **Schema & DDL** | `POST /api/migrations/{id}/schema/discover`<br/>`POST /api/migrations/{id}/schema/approve-findings`<br/>`POST /api/migrations/{id}/schema/generate-ddl`<br/>`POST /api/migrations/{id}/schema/approve-ddl`<br/>`POST /api/migrations/{id}/schema/deploy` | Discover live/offline schema, evaluate 35 compatibility rules, approve findings, generate & approve GoogleSQL DDL, and deploy idempotently to Spanner |
| **Bulk Load** | `POST /api/migrations/{id}/bulk/start`<br/>`POST /api/migrations/{id}/bulk/pause` · `/resume`<br/>`GET /api/migrations/{id}/bulk/progress` | Launch FK-ordered bulk load, pause/resume cleanly at PK checkpoints, stream per-table progress & throughput |
| **CDC Replication** | `GET /api/migrations/{id}/cdc/preflight`<br/>`POST /api/migrations/{id}/cdc/start` · `/stop`<br/>`POST /api/migrations/{id}/cdc/heartbeat`<br/>`GET /api/migrations/{id}/cdc/status` · `/dlq`<br/>`POST /api/migrations/{id}/cdc/dlq/replay`<br/>`POST /api/migrations/{id}/cdc/dlq/{entry_id}/discard` | Inspect MySQL binlog readiness, start/stop ROW CDC streaming, send lag heartbeat, inspect offsets, and list, replay or discard dead letters ([details](backend/docs/CDC_CONSISTENCY.md)) |
| **Data Validation** | `POST /api/migrations/{id}/validation/run`<br/>`GET /api/migrations/{id}/validation/latest`<br/>`GET /api/migrations/{id}/validation/progress` | Trigger 6-level validation job, stream per-table hashing speed, retrieve full JSON/Markdown validation report |
| **Cutover & Rollback** | `GET /api/migrations/{id}/cutover/readiness`<br/>`POST /api/migrations/{id}/cutover/checklist`<br/>`POST /api/migrations/{id}/cutover/begin` · `/finalize` · `/rollback` | Evaluate 5 automated readiness gates, update operator checklist, execute guarded cutover or rollback |
| **Benchmarks & TCO** | `GET /api/migrations/{id}/benchmark/report`<br/>`GET /api/migrations/{id}/benchmark/report.md` | Generate live telemetry benchmark, `100 PU → 4,000 PU` scalability projections, and TCO/downtime report |

---

## 🚀 Quick Start & Deployment

### Option A — Full Docker Compose Stack (Recommended)

Starts the **FastAPI Control Plane** (`:8000`, OAuth loopback `:8085`), the **Background Migration Worker**, and a local PostgreSQL 16 state store (or automatically connects to **Neon Serverless PostgreSQL** if configured in `backend/.env`).

```bash
cd backend
cp .env.example .env
# Edit backend/.env with your STATE_DB_URL (Neon or local Postgres) & optional Spanner/MySQL defaults
docker compose up --build
```

Open the live control plane at **[http://localhost:8000](http://localhost:8000)** (API docs at **[http://localhost:8000/docs](http://localhost:8000/docs)**).

---

### Option B — Connecting Neon Serverless PostgreSQL + Neon Realtime (`$0 / month`)

Configure `backend/.env` with your Neon pooled connection string and Realtime endpoint/secret:

```env
# Neon Serverless PostgreSQL (State & Metadata Store)
STATE_DB_URL=postgresql+psycopg://<neon-user>:<neon-password>@<neon-pooler-host>/neondb?sslmode=require

# Neon Realtime (Live-SQL WebSocket Push — server seals Compact-JWE tokens)
NEON_REALTIME_URL=https://<neon-realtime-host>/
NEON_REALTIME_SECRET=<your-neon-realtime-secret>
NEON_REALTIME_TTL_SECONDS=600
```

> **Security Architecture:** `NEON_REALTIME_SECRET` stays strictly on the FastAPI backend. The browser never receives database credentials or the signing key—only short-lived, read-only Compact-JWE tokens scoped to the active `migration_id`.

---

### Option C — Self-Contained Offline Demo (Zero Cloud Account Required)

Test the complete control plane end-to-end locally with a bundled **MySQL 8.0 demo database** (`ROW` binlog pre-enabled) and **Cloud Spanner Emulator**:

```bash
cd backend
docker compose --profile demo up --build
```

---

### Option D — Local Python Development & Automated Test Suite

```bash
cd backend
python -m venv .venv

# Windows PowerShell
.\.venv\Scripts\Activate.ps1
# macOS / Linux
# source .venv/bin/activate

pip install -r requirements.txt
pytest -v
```

Run the API and background worker in two terminals:

```bash
# Terminal 1 — FastAPI Control Plane
uvicorn app.main:app --host 127.0.0.1 --port 8000 --reload

# Terminal 2 — Durable Background Worker
python -m app.worker
```

---

### Option E — Standalone Root Pipeline Utilities

The repository root also includes lightweight standalone CLI utilities for direct MySQL → Spanner experimentation:

| Script | Purpose |
| :--- | :--- |
| [`migration.py`](migration.py) | Standalone FK-ordered bulk loader from MySQL to Cloud Spanner |
| [`cdc_sync.py`](cdc_sync.py) | Standalone MySQL binlog `ROW` CDC streamer to Cloud Spanner |
| [`check_mysql_cdc.py`](check_mysql_cdc.py) | MySQL binlog format, GTID, and replication privilege preflight check |
| [`verify_migration.py`](verify_migration.py) | Standalone row count, aggregate, and integrity verification script |
| [`schema_spanner.sql`](schema_spanner.sql) | Reference Cloud Spanner GoogleSQL DDL for the 4-table B2B dataset |

---

## 📁 Repository Structure

```text
Thales_Migration/
├── README.md                                 # Comprehensive project documentation & visual showcase
├── PROJECT_STATUS.md                         # Executive technical status & live telemetry report
├── MIGRATION_PROGRESS_RECORD.md              # Historical migration progress log
├── docs/
│   └── assets/                               # Sanitized live UI screenshots (01–08) & high-DPI charts
├── migration.py                              # Standalone bulk loader CLI
├── cdc_sync.py                               # Standalone binlog CDC CLI
├── check_mysql_cdc.py                        # Standalone MySQL binlog preflight CLI
├── verify_migration.py                       # Standalone validation CLI
├── test_cdc_demo.py                          # Live DML CDC demo harness
├── schema_spanner.sql                        # Reference Cloud Spanner GoogleSQL schema
└── backend/                                  # Production Dockerized Control Plane & Agent Engine
    ├── Dockerfile                            # Multi-stage Python 3.12 non-root container image
    ├── docker-compose.yml                    # API + Worker + Postgres (+ optional demo profile)
    ├── requirements.txt                      # Pinned Python dependencies
    ├── .env.example                          # Clean environment template (zero secrets)
    ├── README.md                             # Backend-specific operational runbook
    ├── docs/
    │   ├── BENCHMARK_AND_COST_REPORT.md      # Detailed benchmark, scaling & TCO analysis
    │   └── runbook.md                        # Operational & cutover runbook
    ├── app/
    │   ├── main.py                           # FastAPI application entrypoint & static dashboard
    │   ├── worker.py                         # Durable background job poller & lease manager
    │   ├── config.py                         # Pydantic v2 settings & Neon/Spanner/MySQL config
    │   ├── db.py & models.py                 # SQLAlchemy 2.0 session & 12 ORM metadata tables
    │   ├── api/                              # REST routers (connections, migrations, schema, bulk,
    │   │                                     #   validation, cdc, cutover, benchmark, realtime)
    │   ├── agents/                           # 7 deterministic migration & validation agents
    │   ├── connectors/                       # MySQL & Cloud Spanner clients + SQL builders
    │   ├── orchestration/                    # 16-state FSM, job queue & transition guards
    │   ├── rules/                            # compatibility_rules.yaml (35 rules) & type_mappings.yaml
    │   ├── services/                         # Benchmark, CDC monitor, connection store, SSE,
    │   │                                     #   Neon Realtime Compact-JWE sealer
    │   └── static/                           # Integrated v5 light-mode dashboard + Neon Realtime SDK
    ├── scripts/                              # OAuth login, Neon Postgres migration & benchmark CLIs
    ├── seed/                                 # Sample B2B MySQL schema & seed scripts
    └── tests/                                # 5 automated pytest suites (19/19 passing)
```

---

## 🧪 Automated Verification & Security Hygiene

### Automated Test Suite — `19 / 19 Passing` (`pytest -v`)

| Test Suite | Tests | Scope Verified | Result |
| :--- | :---: | :--- | :---: |
| [`tests/test_schema_agents.py`](backend/tests/test_schema_agents.py) | 3 | Offline DDL parser, 35 compatibility rules, GoogleSQL DDL generation & Fast Bulk Mode | ✅ **3/3 PASS** |
| [`tests/test_end_to_end.py`](backend/tests/test_end_to_end.py) | 5 | Full 16-state FSM lifecycle, bulk load, 6-level validation, cutover gates, rollback | ✅ **5/5 PASS** |
| [`tests/test_cdc_agent.py`](backend/tests/test_cdc_agent.py) | 4 | ROW binlog `INSERT`/`UPDATE`/`DELETE` batching, FK ordering, idempotency, DLQ routing | ✅ **4/4 PASS** |
| [`tests/test_connections.py`](backend/tests/test_connections.py) | 4 | Runtime MySQL/Spanner connection vault, secret masking, OAuth configuration | ✅ **4/4 PASS** |
| [`tests/test_benchmark.py`](backend/tests/test_benchmark.py) | 3 | Live telemetry aggregation, `100 PU → 4,000 PU` scaling math, TCO & Markdown export | ✅ **3/3 PASS** |

### Security & Secret Hygiene Guarantees
- **Zero Secrets Committed:** All `.env`, `.neon`, OAuth tokens, service-account JSONs, and local SQLite state files are strictly `.gitignore`d; automated secret regex scanning returns `0` matches across the entire repository.
- **Server-Side Credential Isolation:** Runtime MySQL passwords, OAuth client secrets, refresh tokens, and `NEON_REALTIME_SECRET` are stored exclusively server-side and never returned in API JSON responses.
- **Sanitized Documentation Assets:** Every screenshot and chart in [`docs/assets/`](docs/assets/) has been visually audited and sanitized to remove live IPs, GCP project IDs, and OAuth client IDs.

---

## 👥 Team & Contributors

Built collaboratively by students of **GLA University, Mathura** for the **Thales Group Enterprise Database Migration Challenge (Agenda #10)**.

<table>
  <tr>
    <td align="center" width="33%" valign="top">
      <a href="https://github.com/jadaunaryansingh">
        <img src="https://github.com/jadaunaryansingh.png?size=140" width="110" style="border-radius:50%" alt="Aryan Singh Jadaun"/><br/>
        <b>Aryan Singh Jadaun</b>
      </a><br/>
      <a href="https://github.com/jadaunaryansingh"><code>@jadaunaryansingh</code></a><br/><br/>
      <b>Backend Control Plane, Orchestration & Cloud Architecture</b><br/><br/>
      <sub>FastAPI control plane · 16-state durable FSM · 35-rule compatibility engine · GoogleSQL DDL & Fast Bulk Mode · Resumable parallel loader · 6-level SHA-256 validator · Guarded cutover/rollback · Neon Serverless Postgres 18.7 & Neon Realtime Compact-JWE integration · Docker Compose</sub>
    </td>
    <td align="center" width="33%" valign="top">
      <a href="https://github.com/Lazy-Panda78">
        <img src="https://github.com/Lazy-Panda78.png?size=140" width="110" style="border-radius:50%" alt="Yash Upadhyay"/><br/>
        <b>Yash Upadhyay</b>
      </a><br/>
      <a href="https://github.com/Lazy-Panda78"><code>@Lazy-Panda78</code></a><br/><br/>
      <b>Cloud Spanner Engineering, Data Infrastructure & CDC Pipeline</b><br/><br/>
      <sub>Google Cloud Spanner provisioning & GoogleSQL schema design · 3.06M-row B2B MySQL 8.0.42 source dataset & shared Tailscale host · FK-ordered bulk loading pipeline · Real-time MySQL ROW binlog CDC implementation & live DML verification</sub>
    </td>
    <td align="center" width="33%" valign="top">
      <a href="https://github.com/samarthverma4">
        <img src="https://github.com/samarthverma4.png?size=140" width="110" style="border-radius:50%" alt="Samarth Verma"/><br/>
        <b>Samarth Verma</b>
      </a><br/>
      <a href="https://github.com/samarthverma4"><code>@samarthverma4</code></a><br/><br/>
      <b>Enterprise Migration Dashboard UI/UX & Interaction Design</b><br/><br/>
      <sub>Dashboard v5 light-mode visual system · Responsive 8-page application shell · Expandable 11-stage control plane ribbon · Typography & motion system · Interactive checkpoint, validation & cutover operator views</sub>
    </td>
  </tr>
</table>

<div align="center">

---

<sub>Engineered for <b>Thales Group × GLA University</b> · Enterprise Database Migration Framework (MySQL 8.0 → Google Cloud Spanner) · Powered by FastAPI, Docker, Neon Serverless PostgreSQL 18.7 & Neon Realtime.</sub>

</div>
