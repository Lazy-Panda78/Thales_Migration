# MySQL to Google Cloud Spanner Migration — Technical Progress Record

**Project:** B2B Software Commerce Database Migration (Thales)  
**Date:** 23 December 2026  
**Source Database:** Local MySQL Server 8.0.42 (`b2b_software_migration`)  
**Target Database:** Google Cloud Spanner (`project-e5f241e4-291d-45a2-97c` / `thales-migration-dev` / `b2b_software_migration`)  
**Region & Tier:** `regional-asia-south1` (Mumbai), `FREE_INSTANCE` (Enterprise edition, 90-day trial, expires `2027-03-23`, `REMOVE_AFTER_GRACE_PERIOD`, **$0 cost**)

---

## 1. Summary of Completed Phases

| Phase | Scope | Status |
|---|---|---|
| Phase 1 | Local project inspection & backup of emulator PoC | Completed |
| Phase 2 | Google Cloud CLI auth, project/IAM/billing/API verification | Completed |
| Phase 3 | Provision Cloud Spanner Free Trial instance & database | Completed |
| Phase 4 | Connect Python client securely via Application Default Credentials (ADC) | Completed |
| Phase 5 | Translate and apply 4-table GoogleSQL schema, FKs & indexes | Completed |
| Phase 6 | FK-consistent sample migration (10 rows/table) & verification | Completed |
| Phase 7 | Full dataset migration (3,065,024 rows) & row-count match | Completed |
| Phase 8 | Real-time MySQL binlog CDC (`INSERT`/`UPDATE`/`DELETE`) & verification | Completed |

---

## 2. What We Implemented & Why

1. **Isolated Cloud Setup (preserving emulator PoC)**
   - Backed up original emulator scripts to `backup_emulator_poc/`.
   - Created a dedicated `gcloud` configuration named `cloud` while keeping `emulator` intact.
   - Authenticated via official OAuth + Application Default Credentials (ADC) as `yash.upadhyay_cs.aiml24@gla.ac.in` (no service account JSON keys stored in source code).
2. **Low-Cost Cloud Spanner Environment**
   - Provisioned `thales-migration-dev` as a **90-day Free Trial instance** (`FREE_INSTANCE`, up to 10 GiB storage, `$0` cost, does not consume the team's `$300` credits).
   - Configured `expire-behavior=remove-after-grace-period` to prevent accidental auto-upgrade to paid billing.
3. **1:1 GoogleSQL Schema Translation** (`schema_spanner.sql`)
   - Migrated all 4 tables (`features`, `customers`, `products`, `orders`), preserving primary keys, unique indexes, secondary indexes, and foreign key constraints (`fk_products_feature`, `fk_orders_customer`, `fk_orders_product`).
   - Mapped MySQL types cleanly: `BIGINT`/`INT`/`SMALLINT` → `INT64`, `VARCHAR`/`CHAR` → `STRING(N)`, `DECIMAL(p,s)` → `NUMERIC` (exact `Decimal` precision), `DATETIME` → `TIMESTAMP` (converted to UTC).
4. **Resumable Full Migration Pipeline** (`migration.py`)
   - Keyset pagination (`WHERE pk > last_pk ORDER BY pk LIMIT batch_size`), FK-dependency table order (`features` → `customers` → `products` → `orders`), idempotent `insert_or_update`, exponential backoff retries, bounded parallel writes (`--workers`), and contiguous checkpointing (`.migration_checkpoint.json` + `--resume`).
   - Migrated **3,065,024 rows** with exact source/target row count parity.
5. **Verification Script** (`verify_migration.py`)
   - Compares row counts across MySQL and Cloud Spanner, checks foreign-key orphan counts, and supports `--samples`.
6. **Real-Time Log-Based CDC** (`cdc_sync.py` + `check_mysql_cdc.py` + `test_cdc_demo.py`)
   - Evaluated MySQL Binlog (Python `mysql-replication`, `$0`), polling (`$0`, misses hard deletes), and Datastream + Dataflow (paid, ~`$145–$205/month` 24/7 with Cloud SQL + Spanner).
   - Selected **MySQL Binlog → Cloud Spanner via Python** for cost efficiency and compatibility with local MySQL 8.0 (`log_bin=ON`, `binlog_format=ROW`, `binlog_row_image=FULL`).
   - Checkpoints exact `(log_file, log_pos)` in `.cdc_checkpoint.json` after each applied event.

---

## 3. Key Commands Executed

```powershell
# Separate gcloud configuration (preserving emulator)
gcloud config configurations create cloud --no-activate
gcloud --configuration=cloud auth login yash.upadhyay_cs.aiml24@gla.ac.in
gcloud --configuration=cloud config set project project-e5f241e4-291d-45a2-97c
gcloud --configuration=cloud auth application-default login

# Create $0 Free Trial Spanner instance & database
gcloud --configuration=cloud spanner instances create thales-migration-dev `
  --config=regional-asia-south1 `
  --description="Thales Migration Dev" `
  --instance-type=free-instance `
  --expire-behavior=remove-after-grace-period
gcloud --configuration=cloud spanner databases create b2b_software_migration `
  --instance=thales-migration-dev

# Apply GoogleSQL schema
gcloud --configuration=cloud spanner databases ddl update b2b_software_migration `
  --instance=thales-migration-dev `
  --ddl-file=D:\Thales\mysql-spanner-migration\schema_spanner.sql

# Phase 6 (sample) & Phase 7 (full 3.06M-row migration)
python migration.py --limit 10
python migration.py --full --batch-size 1000 --workers 2
python verify_migration.py

# Phase 8 (CDC readiness, install & live verification)
python check_mysql_cdc.py
pip install mysql-replication PyMySQL
python cdc_sync.py --from-current --max-events 3
python test_cdc_demo.py
```

---

## 4. Problems Encountered & Resolutions

| Issue | Root Cause | Resolution |
|---|---|---|
| Wrong GCP account initially active (`yashupadhyaywork123@gmail.com`) | Active gcloud config had no billing-enabled team project | Created `cloud` config and authenticated with `yash.upadhyay_cs.aiml24@gla.ac.in` |
| Wrong project shown in Cloud Console (`tonal-premise-518511-e1`) | Two projects shared the display name `My First Project` | Switched directly to `project-e5f241e4-291d-45a2-97c` by project ID |
| Spanner instance display name rejected | Exceeded 30-character limit | Shortened description to `"Thales Migration Dev"` |
| `ValueError: Cannot re-use single-use snapshot` | `database.snapshot()` defaults to single-use | Updated `verify_migration.py` to manage snapshot lifecycle explicitly |
| Cloud Monitoring `400` stderr warnings | `google-cloud-spanner 3.71.0` built-in metrics export quirk | Added `disable_builtin_metrics=True` to `spanner.Client(...)` |
| Sample test migrated `0` orders | Random FKs in first 10 orders weren't in IDs 1–10 | Updated `--limit` mode to pull exact parent FK rows for sampled orders |
| `Read-only transaction timestamp ... exceeded maximum timestamp staleness` | Single `multi_use=True` snapshot stayed open longer than Spanner's `1h` retention | Switched `verify_migration.py` to a fresh single-use snapshot per query |
| `KeyError: 'customer_id'` in `cdc_sync.py` | MySQL 8.0 default `binlog_row_metadata=MINIMAL` caused `pymysqlreplication` to emit `UNKNOWN_COL{i}` | Added `ctl_connection_settings` + `normalize_row()` positional column-name fallback |

---

## 5. Verification Results

### Full Dataset Migration (Phase 7)
| Table | Spanner Rows | MySQL Rows | Match |
|---|---:|---:|---|
| `features` | 24 | 24 | MATCH |
| `customers` | 150,000 | 150,000 | MATCH |
| `products` | 15,000 | 15,000 | MATCH |
| `orders` | 2,900,000 | 2,900,000 | MATCH |
| **Total** | **3,065,024** | **3,065,024** | **MATCH** |

- `orphan_product_feature_refs`: `0` (OK)  
- Note: Full `orders` orphan checks timed out earlier due to the stale `multi_use=True` snapshot; `verify_migration.py` is now fixed to use fresh snapshots per query (and Spanner enforces FK constraints on every write).

### Real-Time Binlog CDC (Phase 8)
Tested using temporary record `customer_id=9999999` (`test_cdc_demo.py`):
- **INSERT** (`city='Pune'`, `credit_limit=500000.00`) → `[PASS]` replicated to Spanner in ~1s
- **UPDATE** (`city='Bengaluru'`, `credit_limit=750000.00`) → `[PASS]` replicated to Spanner in ~1s
- **DELETE** (`customer_id=9999999`) → `[PASS]` removed from Spanner (`None`)
- Checkpoint saved: `LENOVO-bin.000379:3898`

---

## 6. Cost & Resource Protection Notes

- Current Cloud Spanner instance `thales-migration-dev` is on the **90-day Free Trial** (**$0** cost, expires `2027-03-23`, auto-removed after grace period rather than upgrading to paid).
- The team's `$300` credits remain untouched by our Spanner instance and Python binlog CDC.
- **Note:** Billing balance cannot be read by `roles/admin`; project owner (`projthales.2026@gmail.com`) should verify remaining credits and budget alerts in Cloud Billing Console.
- Local Spanner Emulator (`migration-demo` / `emulator` gcloud config) and `backup_emulator_poc/` remain untouched.

---

## 7. Next Planned Steps

1. Re-run `python verify_migration.py` (using the updated per-query snapshot fix) to capture a single clean run of all 3 orphan FK checks.
2. Check Spanner database storage usage in Cloud Console (`thales-migration-dev` → `b2b_software_migration`) against the 10 GiB free limit.
3. Run multi-table CDC tests (`features`, `products`, `orders`) and simulate crash/restart recovery from `.cdc_checkpoint.json`.
4. Document **Datastream + Dataflow** as the managed production upgrade architecture for the final Thales presentation.
5. Before the trial expires (`2027-03-23`), decide whether to delete `thales-migration-dev` or export/upgrade for final demo.
