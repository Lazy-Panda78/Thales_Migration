# Managed CDC for MySQL

Changes reach Spanner in three steps:

```
MySQL binlog --> Datastream --> Cloud Storage (Avro files) --> consumer in the worker --> Spanner
                 Google runs    durable buffer                 this repository
```

The bulk loader still copies existing rows. Datastream only delivers changes. PostgreSQL, SQL Server, Oracle and SQLite
keep the polling comparison in `cdc_agent.py`.

MySQL has no other CDC path: without the Datastream settings below, bulk load and validation work and starting CDC
returns a clear error. The offline demo therefore has no MySQL CDC, unless `CDC_LOCAL_FILES_DIR` provides change files.

## Who guarantees what

| Property | Datastream | This application |
|---|---|---|
| Delivery | [At least once](https://docs.cloud.google.com/datastream/docs/events-and-streams) | Reads every file until it is applied (`cdc_files`) |
| Duplicates | Possible | Ignored: same source position and same content |
| Order | Not guaranteed | Each target key keeps the position of its last change (`cdc_row_versions` in Spanner) |
| Existing rows | Backfill is turned off | Bulk loader; the stream starts before the first row is copied |
| Source transactions | Not kept together | Each row is correct when all files are applied; before that, related rows can be briefly out of step |
| Unsupported events | Dropped and counted | The count opens an issue that blocks the cutover |
| Lag | Reports freshness, 0 when idle | Optional probe row measures the real delay |
| Completeness | None | Cutover preparation compares source and target row by row |

The consumer keeps no exactly-once promise from any service. It gets the same effect because a row and its version are
written in one Spanner transaction, and a file is marked as applied only after that commit.

### Order of changes

Datastream documents `sort_keys` for ordering. For MySQL they begin with the source timestamp, which MySQL sets when a
statement *starts*. A statement that waited for a lock can commit later with an earlier timestamp, so this application
orders by binlog file number and position only.

All rows of one statement can share a position. If two different changes of one key have the same position (for example
`UPDATE t SET id = id + 1`), the files do not say which came last. The consumer then copies the current source row.

### Parked keys

Files arrive in any order, so a child row can come before its parent, or a unique value can still be taken. Such keys are
*parked* (key only, no values) and retried from the current source row. After `CDC_PARK_MAX_SECONDS` they become dead
letters. Any later change of the key settles both.

## What stops or pauses replication

| Situation | Effect | What to do |
|---|---|---|
| Bucket, Spanner, MySQL or state database unavailable | Status `degraded`, retried for `CDC_OUTAGE_MAX_SECONDS` | Nothing, or start CDC again later |
| Missing permission | Job fails at once, nothing is marked as applied | Fix IAM, start CDC |
| Value rejected by Spanner | Dead letter; the job stops at `CDC_MAX_DLQ_EVENTS` | Fix the cause, stop CDC, `POST /cdc/dlq/replay` |
| Nullable column added | That table pauses | Discover, approve and deploy the schema, restart CDC |
| Column dropped, renamed, retyped or added with a default | That table pauses | Correct the target table, then reload it (below) |
| `TRUNCATE`, dropped partition | No event exists. Found by row counts (`CDC_ROW_COUNT_INTERVAL_SECONDS`) or the cutover comparison | Reload with `remove_extra_rows` |
| Datastream dropped events | Issue `unsupported_events` | Read the stream's log, reload those tables, resolve the issue |
| Failover to another MySQL server, binlog reset | Job refuses to continue | Reload every table with `reset_checkpoints` |
| Stream deleted or permanently failed | A new stream repeats all changes from the first position | Start CDC. If that binlog is gone: reload |

Reload one table while the others keep their state:

```
POST /api/migrations/{id}/bulk/start  {"tables": ["orders"], "reset_checkpoints": true, "remove_extra_rows": true}
```

`remove_extra_rows` deletes target rows whose key the source no longer has.

## Set-up

1. **MySQL**: `log_bin=ON`, `binlog_format=ROW`, `binlog_row_image=FULL`, retention of at least 7 days, and a user with
   `REPLICATION SLAVE, REPLICATION CLIENT, SELECT`. `GET /cdc/readiness` checks this. It also refuses foreign keys with
   `ON DELETE SET NULL`, `ON UPDATE CASCADE` or `ON UPDATE SET NULL`, because MySQL does not log the child rows they change.
2. **Google Cloud**, in a project you are allowed to use:

   ```
   cd deploy/managed_cdc
   terraform init
   terraform apply -var project=... -var location=... -var bucket=... -var mysql_host=... -var mysql_user=...
   gcloud secrets versions add migration-cdc-mysql-password --data-file=password.txt   # then delete password.txt
   terraform apply ... -var create_connection_profiles=true
   ```

   The password goes to Secret Manager only, never into Terraform state. The worker identity can operate streams, read
   the bucket and read metrics; it cannot read the password. Destroying the configuration does not remove streams that
   the application created.
3. **Application**: copy the `environment` output to the settings of both API and worker. Credentials are the ones
   already used for Spanner. Prefer application default credentials (`GOOGLE_APPLICATION_CREDENTIALS` can point to a
   Workload Identity Federation configuration, which contains no secret) over a service account key.
4. **Optional probe**, recommended because freshness is 0 both when everything arrived and when nothing arrives:
   `CREATE TABLE cdc_probe (id INT PRIMARY KEY, token VARCHAR(64))`, `INSERT, UPDATE, DELETE` on it for the application's
   MySQL user, and `CDC_PROBE_TABLE=cdc_probe` before the stream is created.
5. Keep at least one worker running. A platform that scales the worker to zero stops replication.

| Setting | Default | Meaning |
|---|---|---|
| `DATASTREAM_PROJECT` | Spanner project | Project of the streams |
| `DATASTREAM_LOCATION`, `DATASTREAM_SOURCE_PROFILE`, `DATASTREAM_DESTINATION_PROFILE` | | Region and connection profile IDs |
| `CDC_BUCKET`, `CDC_BUCKET_PREFIX` | , `cdc` | Where the files are |
| `CDC_FILE_ROTATION_SECONDS` | 15 | How long Datastream collects a file (15 to 60). Main part of the lag |
| `CDC_LIST_INTERVAL_SECONDS`, `CDC_FULL_LIST_INTERVAL_SECONDS` | 5, 600 | Quick listing of recent folders, and complete listing |
| `CDC_MAX_BATCH_FILES`, `CDC_MAX_BUFFERED_ROWS` | 200, 10000 | Work and memory limits per round. The bucket holds the rest |
| `CDC_PARK_MAX_SECONDS` | 900 | When a parked key becomes a dead letter |
| `CDC_MANAGED_MAX_LAG_SECONDS` | 120 | Lag above this is shown as unhealthy |
| `CDC_PROBE_TABLE`, `CDC_PROBE_INTERVAL_SECONDS` | , 30 | End-to-end lag probe |
| `CDC_ROW_COUNT_INTERVAL_SECONDS` | 0 (off) | Compare `COUNT(*)` when idle. Reads whole tables |
| `CDC_LOCAL_FILES_DIR` | | Read files from a folder instead of the bucket (tests, demos) |

## Operation

`GET /cdc/pipeline` returns the stream state, files applied and waiting, parked keys and open issues; the dashboard's CDC
page shows the same. `POST /cdc/stream/pause` and `/resume` control Datastream; stopping the CDC job does not pause it,
and files then wait in the bucket. A paused stream must resume before MySQL deletes the binlogs it still needs.

Versions stay in `cdc_row_versions` after the migration. When it is complete and the stream is deleted:
`DROP TABLE cdc_row_versions`, then delete the bucket.

## Cutover

`POST /cutover/prepare` is required before `/cutover/approve`:

1. Set MySQL to read-only (`freeze_source`), or confirm that all writers have stopped (`writes_stopped`).
2. Wait for Datastream to catch up, then pause the stream. It reports `PAUSED` only after delivering what it has read.
3. List every file and wait until all are applied, with no parked keys, dead letters or open issues.
4. Check that the binlog position has not moved, then compare all tables including every row hash.

Step 4 is the proof; the others make it succeed. If any step fails, MySQL is writable again and the stream resumes.
`quick` replaces the row hashes by counts and sums and is recorded in the report. The wait before step 4 is limited by
`CUTOVER_DRAIN_TIMEOUT_MINUTES`. `/cutover/approve` checks that the source has not changed since. A rollback resumes the
stream.

## Limits

- Tables need a primary key. A source table must not be named `cdc_row_versions`.
- Datastream has its own [limits for MySQL](https://docs.cloud.google.com/datastream/docs/sources-mysql), such as event size.
- Binlog positions above 2^31-1 cannot be a start position; run `FLUSH BINARY LOGS` first.
- Lag is tens of seconds, because files are closed every 15 to 60 seconds.
- One consumer per migration. Two would be safe but not faster.

## Tests

`pytest` needs no services. Decoding is tested with files that Datastream wrote (`tests/fixtures/datastream`). The
integration tests use a real MySQL binlog and the Spanner emulator and simulate only Datastream:

```
docker run -d -p 9010:9010 gcr.io/cloud-spanner-emulator/emulator
CDC_IT_MYSQL_PORT=3307 SPANNER_EMULATOR_HOST=127.0.0.1:9010 pytest tests/integration
```

The MySQL server must run locally with `binlog_row_metadata=FULL`. Tests create and drop their own database.

**Not verified without a Google Cloud project:** creating and running a stream, the metric names, the JSON and SET
encoding (assumed: JSON text, comma-separated labels), GTID mode, where a stream starts exactly, and the real lag.
`python -m scripts.capture_datastream_fixtures --help` collects those facts from a project you choose.
