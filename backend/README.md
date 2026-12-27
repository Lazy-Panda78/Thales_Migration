# Enterprise Database Migration Control Plane (`backend/`)

Rule-based, agent-orchestrated FastAPI backend for migrating MySQL workloads to Google Cloud Spanner (Thales × GLA University).

## Architecture & Agents

| Module / Agent | File | Responsibility |
|---|---|---|
| **1. Schema Discovery Agent** | `app/agents/schema_discovery.py` | Metadata-only inspection via MySQL `INFORMATION_SCHEMA` (+ binlog config) or offline SQLGlot DDL parsing |
| **1b. Compatibility Agent** | `app/agents/compatibility.py` | Evaluates 35 deterministic rules (`app/rules/compatibility_rules.yaml`) across types, keys, FKs, indexes, objects & binlog |
| **2. DDL Transformation Agent** | `app/agents/ddl_transformer.py` | Generates GoogleSQL Cloud Spanner DDL in FK topological order + exact column conversion metadata |
| **2b. Schema Deployment Agent** | `app/agents/schema_deployer.py` | Idempotently deploys DDL to Cloud Spanner (skips tables/indexes already present on `thales-migration-dev`) |
| **3. Bulk Migration Agent** | `app/agents/bulk_loader.py` | FK-ordered, keyset-paginated, parallel-partitioned bulk copy with Spanner mutation/byte guards, retries, poison-row isolation & resumable checkpoints |
| **4. Data Validation Agent** | `app/agents/validator.py` | Multi-level validation: schema, row counts, **aggregates (`SUM`/`MIN`/`MAX`/`COUNT`/ENUM `GROUP BY`)**, **chunked canonical SHA-256 + XOR/SUM64 hashes**, boundary+random samples, and FK orphan checks |
| **5. Migration Dashboard & SSE** | `app/static/index.html`, `app/api/migrations.py` | Built-in live dashboard served at `/` with Server-Sent Events (`/stream`), REST APIs (`/docs`), and live CDC start/stop/readiness & lag panel |
| **6. Cutover & Recovery Agent** | `app/agents/cutover.py` | Automated readiness gates, interactive operator checklist, source freeze + final validation, and reconciliation-based rollback |
| **7. Real-Time CDC Agent** | `app/agents/cdc_agent.py`, `app/api/cdc.py`, `app/services/cdc_monitor.py` | Integrated MySQL 8.0 ROW binlog -> Cloud Spanner CDC (`mysql-replication`): `INSERT`/`UPDATE`/PK-change/`DELETE`, `UNKNOWN_COL` normalization, retries, DLQ isolation, DB + JSON checkpointing, and MySQL binlog readiness inspection |
| **Orchestrator & Worker** | `app/orchestration/`, `app/worker.py` | Durable state machine + PostgreSQL `FOR UPDATE SKIP LOCKED` job queue with non-blocking CDC worker threads and stale-worker recovery |

## Quick Start

### 1. Configure `.env`
```bash
cd backend
cp .env.example .env
```
Place your GCP service-account key at `backend/secrets/gcp-key.json` (git-ignored).

### 2. Choose your PostgreSQL Control-Plane Store

- **Google Cloud SQL for PostgreSQL (direct SSL):**
  Set in `.env`:
  ```env
  STATE_DB_URL=postgresql+psycopg://<user>:<password>@<cloud-sql-ip>:5432/<db>?sslmode=require
  ```
  Run:
  ```bash
  docker compose up --build
  ```
- **Google Cloud SQL for PostgreSQL (via Auth Proxy — recommended if no public IP allowlist):**
  Set in `.env`:
  ```env
  CLOUD_SQL_CONNECTION_NAME=<project>:<region>:<instance>
  STATE_DB_URL=postgresql+psycopg://<user>:<password>@cloud-sql-proxy:5432/<db>
  ```
  Run:
  ```bash
  docker compose --profile cloudsql up --build
  ```
- **Local PostgreSQL + Demo MySQL + Spanner Emulator (zero-cost offline demo):**
  ```bash
  docker compose --profile local-db --profile demo up --build
  ```
  Then initialize the emulator database:
  ```bash
  curl -X POST http://localhost:8000/api/connections/emulator/init
  ```

Open the live dashboard at **http://localhost:8000/** and interactive OpenAPI docs at **http://localhost:8000/docs**.

## Running Real-Time CDC (Integrated & Standalone CLI)

Real-time MySQL 8.0 binlog CDC (integrated from `Lazy-Panda78/Thales_Migration`) can be run in **two ways**:

### Option A: Directly from the Dashboard / Control-Plane API (Recommended)
- Check MySQL binlog readiness: `GET /api/migrations/{id}/cdc/readiness`
- Start continuous CDC (auto-resumes from DB checkpoint, file checkpoint, or bulk start binlog boundary):
  `POST /api/migrations/{id}/cdc/start` (`{"from_current": false, "dry_run": false}`)
- Monitor lag, throughput, DLQ & checkpoint: `GET /api/migrations/{id}/cdc/status`
- Stop cleanly with checkpoint flush: `POST /api/migrations/{id}/cdc/stop`

### Option B: Standalone CLI Scripts (`backend/scripts/`)
```powershell
# 1. Inspect MySQL binlog readiness
python scripts/check_mysql_cdc.py

# 2. Run standalone CDC (optionally pushing live heartbeats to the dashboard)
python scripts/cdc_sync.py --from-current --api-url http://localhost:8000 --migration-id <MIGRATION_ID>

# 3. Verify live INSERT / UPDATE / DELETE replication on synthetic customer_id=9999999
python scripts/test_cdc_demo.py
```

External CDC workers can also continue pushing heartbeats to `POST /api/migrations/{id}/cdc/heartbeat` or writing `CDC_CHECKPOINT_FILE`.

## Running Tests Locally
```bash
cd backend
python -m venv .venv
# Windows:
.venv\Scripts\python -m pip install -r requirements-dev.txt
.venv\Scripts\pytest -v
```
