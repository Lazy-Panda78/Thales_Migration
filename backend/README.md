# Enterprise Database Migration Control Plane (`backend/`)

Deterministic, rule-based, agent-orchestrated FastAPI backend + live web dashboard for migrating active MySQL workloads to Google Cloud Spanner with near-zero downtime.

## Architecture & Agents

| Module / Agent | File | Responsibility |
|---|---|---|
| **0. Runtime Connection Manager** | `app/services/connection_store.py`, `app/api/connections.py` | Configure, test, and save MySQL Workbench (with SSL/TLS) and Cloud Spanner (ADC / OAuth JSON / Service Account JSON / Emulator) directly from the UI without hardcoding secrets |
| **1. Schema Discovery Agent** | `app/agents/schema_discovery.py` | Metadata-only inspection via MySQL `INFORMATION_SCHEMA` (+ binlog config) or offline SQLGlot DDL parsing |
| **1b. Compatibility Agent** | `app/agents/compatibility.py` | Evaluates 35 deterministic rules (`app/rules/compatibility_rules.yaml`) across types, keys, FKs, indexes, objects & binlog |
| **2. DDL Transformation Agent** | `app/agents/ddl_transformer.py` | Generates GoogleSQL Cloud Spanner DDL in FK topological order + exact column conversion metadata |
| **2b. Schema Deployment Agent** | `app/agents/schema_deployer.py` | Idempotently deploys DDL to Cloud Spanner (skips tables/indexes already present on target) |
| **3. Bulk Migration Agent** | `app/agents/bulk_loader.py` | FK-ordered, keyset-paginated, parallel-partitioned bulk copy with Spanner mutation/byte guards, retries, poison-row isolation & resumable checkpoints |
| **4. Data Validation Agent** | `app/agents/validator.py` | 6-level validation: schema, row counts, **aggregates (`SUM`/`MIN`/`MAX`/`COUNT`/ENUM `GROUP BY`)**, **chunked canonical SHA-256 + XOR/SUM64 hashes**, boundary+random samples, and FK orphan checks |
| **5. Migration Dashboard & Realtime** | `app/static/` (`index.html`, `app.js`, `control.js`, `style.css`, `motion.js`, `icons.js`, `neon-realtime.bundle.js`), `app/api/realtime.py` | Integrated 8-page live dashboard at `/` with expandable 11-stage control plane, interactive MySQL/Spanner connection cards (5 auth modes + Google OAuth loopback), **Neon Realtime Live SQL WebSocket** (server-sealed Compact JWE + automatic SSE fallback), keyboard `/` search, Benchmarks/TCO modal, and live CDC/Validation/Cutover panels |
| **6. Cutover & Recovery Agent** | `app/agents/cutover.py` | Automated readiness gates, interactive operator checklist, source freeze + final validation, and reconciliation-based rollback |
| **7. Real-Time CDC Agent** | `app/agents/cdc_agent.py`, `app/api/cdc.py`, `app/services/cdc_monitor.py` | Integrated MySQL 8.0 ROW binlog → Cloud Spanner CDC (`mysql-replication`): `INSERT`/`UPDATE`/PK-change/`DELETE`, `UNKNOWN_COL` normalization, retries, DLQ isolation, DB + JSON checkpointing, and MySQL binlog readiness inspection |
| **Orchestrator & Worker** | `app/orchestration/`, `app/worker.py` | Durable state machine + PostgreSQL `FOR UPDATE SKIP LOCKED` job queue with non-blocking CDC worker threads and stale-worker recovery |

## Quick Start with Docker (Recommended)

### 1. Start the Full Control Plane Stack (One Command)
```bash
cd backend
docker compose up --build
```
This boots:
- **PostgreSQL 16** control-plane state store (`thales-state-postgres`)
- **FastAPI API & Live Web Dashboard** at **http://localhost:8000/** (OpenAPI docs at **http://localhost:8000/docs**)
- **Background Worker** (`thales-migration-worker`) for Bulk Migration, Validation, and non-blocking Real-Time CDC

Then open **http://localhost:8000/** and enter your **MySQL Workbench** and **Google Cloud Spanner** credentials right in the UI — click **Test Connection** on both and **Save Both & Start Migration →**.

### 2. Full Self-Contained Offline Demo (Seeded MySQL 8 + Spanner Emulator)
```bash
cd backend
docker compose --profile demo up --build
```
- Source MySQL 8 (`mysql-demo`, port `3307`, user `root`, password `changeme`, DB `thales`) comes pre-seeded with `features`, `customers`, `products`, `orders` and `ROW` binlog enabled.
- Target Spanner Emulator runs on `spanner-emulator:9010` (`localhost:9010`). Select **Local Spanner Emulator** in the Target card and click **Init Emulator DB**.

### 3. Deploying on Microsoft Azure (VM, Container Apps, or App Service)
- **Azure VM (Docker Compose):** Run `docker compose up --build` directly on the VM (runs PostgreSQL 16 + API + Worker with persistent volume).
- **Azure Container Apps / Azure App Service (PaaS):**
  - Build/push `backend/Dockerfile` to Azure Container Registry (`Dockerfile` honors Azure's `PORT` env var automatically).
  - Point `STATE_DB_URL` at **Azure Database for PostgreSQL Flexible Server** (with `?sslmode=require`; built-in PgBouncer port `6432` is also supported automatically).
  - Use `EXECUTION_MODE=inline` for a single web container, or `EXECUTION_MODE=worker` when running separate `api` and `worker` containers.

### 4. Using Neon Serverless PostgreSQL + Neon Realtime (`$0/month` Recommended)
```bash
cd backend
cp .env.example .env
# Set STATE_DB_URL / DATABASE_URL, NEON_REALTIME_URL, and NEON_REALTIME_SECRET in .env
# (PgBouncer pooler `prepare_threshold=None` and `postgresql://` -> `postgresql+psycopg://` are auto-detected)
# Optional: migrate existing local SQLite state.db metadata into Neon PostgreSQL:
python scripts/migrate_state_to_postgres.py
docker compose up --build
```

## Authenticating Cloud Spanner Without Service Account Keys
If your GCP organization enforces `iam.disableServiceAccountKeyCreation`:
- **Option A (`gcloud` CLI):** Run `gcloud auth application-default login` and select **Application Default Credentials** in the dashboard.
- **Option B (OAuth Desktop Client — no `gcloud` needed):**
  ```bash
  python scripts/gcp_oauth_login.py --client-secrets-file /path/to/client_secret.json --project <YOUR_GCP_PROJECT_ID>
  ```
  Saves git-ignored `authorized_user` credentials to `backend/secrets/gcp-adc.json`, which works natively inside both the Dashboard and Docker (`/secrets/gcp-adc.json`).

## Managed CDC for MySQL (Datastream)

Datastream reads the binlog and writes Avro files to Cloud Storage; the worker applies them with a version check per row,
so repeated and reordered files are harmless. Design, set-up, operation and limits: [docs/MANAGED_CDC.md](docs/MANAGED_CDC.md).
Infrastructure: `deploy/managed_cdc` (Terraform).

- `GET /api/migrations/{id}/cdc/pipeline`: stream state, files, parked keys, open issues
- `POST /api/migrations/{id}/cdc/stream/pause` and `/resume`
- `GET /api/migrations/{id}/cdc/issues`, `POST /cdc/issues/{issue_id}/resolve`
- `POST /api/migrations/{id}/cutover/prepare`: apply everything, pause the stream and compare all rows before the cutover

## Running Real-Time CDC (Integrated & Standalone CLI)

### Option A: Directly from the Dashboard / API
- `GET /api/migrations/{id}/cdc/readiness` — inspect MySQL binlog variables & active binlog position
- `POST /api/migrations/{id}/cdc/start` — start continuous CDC (auto-resumes from DB checkpoint, file checkpoint, or bulk start binlog boundary)
- `GET /api/migrations/{id}/cdc/status` — live lag, throughput, DLQ & per-table counters
- `POST /api/migrations/{id}/cdc/stop` — graceful stop with checkpoint flush
- `GET /api/migrations/{id}/cdc/dlq` — rows the target rejected (key and error only)
- `POST /api/migrations/{id}/cdc/dlq/replay` — repair rejected rows from the current source data (stop CDC first)
- `POST /api/migrations/{id}/cdc/dlq/{entry_id}/discard` — accept a difference, with an audited reason

Checkpoints, outage handling, dead letters, settings and limitations are described in [docs/CDC_CONSISTENCY.md](docs/CDC_CONSISTENCY.md).

### Option B: Standalone CLI Scripts (`backend/scripts/`)
```bash
python scripts/check_mysql_cdc.py
python scripts/cdc_sync.py --from-current --api-url http://localhost:8000 --migration-id <MIGRATION_ID>
python scripts/test_cdc_demo.py
```

## Running Tests Locally
```bash
cd backend
python -m venv .venv
# Windows:
.venv\Scripts\python -m pip install -r requirements-dev.txt
.venv\Scripts\pytest -v
```
