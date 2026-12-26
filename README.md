# MySQL to Google Cloud Spanner Migration

B2B software-commerce database migration pipeline from **MySQL 8.0** to **Google Cloud Spanner** (`b2b_software_migration`), supporting:

- **GoogleSQL schema** (`features`, `customers`, `products`, `orders`) with foreign keys and secondary indexes
- **FK-ordered bulk migration** with keyset pagination, batching, bounded parallelism, retries, and checkpoint/resume
- **Post-migration validation** (row-count parity, foreign-key orphan checks, sample row inspection)
- **Real-time log-based CDC** from MySQL 8.0 binary logs (`INSERT`, `UPDATE`, `DELETE`) with binlog position checkpointing

## Setup

```powershell
python -m venv migration_env
.\migration_env\Scripts\Activate.ps1
pip install -r requirements.txt
```

Authenticate using Application Default Credentials (no JSON key files):

```powershell
gcloud auth application-default login
```

Configure environment variables (see `.env.example`):

```powershell
$env:MYSQL_PASSWORD = Read-Host "Enter MySQL root password"
```

## Usage

### 1. Apply Cloud Spanner schema
```powershell
gcloud spanner databases ddl update b2b_software_migration `
  --instance=thales-migration-dev `
  --ddl-file=schema_spanner.sql
```

### 2. Migrate data (sample then full)
```powershell
# Safe FK-consistent sample test
python migration.py --limit 10

# Full streaming migration (resumable via .migration_checkpoint.json)
python migration.py --full --batch-size 1000 --workers 2
python migration.py --full --resume --batch-size 1000 --workers 2
```

### 3. Verify migration
```powershell
python verify_migration.py --samples
```

### 4. Check MySQL binlog readiness & run CDC
```powershell
python check_mysql_cdc.py
python cdc_sync.py --from-current
```

In a second terminal, test live `INSERT`, `UPDATE`, and `DELETE` replication on a temporary synthetic ID (`9999999`):

```powershell
python test_cdc_demo.py
```

## Technical Record

See [MIGRATION_PROGRESS_RECORD.md](MIGRATION_PROGRESS_RECORD.md) for architecture notes, commands executed, issues resolved, verification results, and cost notes.
