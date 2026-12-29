# Datastream + Dataflow -> Cloud Spanner (CDC Pipeline)

Managed Google Cloud CDC pipeline targeting `b2b_software_migration` on Spanner instance `thales-migration-dev` (`asia-south1`).

## Architecture

```text
Cloud SQL MySQL 8.0 (db-f1-micro, binlog=ROW, temporary demo source)
   -> Cloud Datastream (CDC-only, Avro -> GCS)
   -> Cloud Storage Bucket + Pub/Sub Notification
   -> Dataflow Flex Template (Cloud_Datastream_to_Spanner, n1-standard-1)
   -> Cloud Spanner (b2b_software_migration + shadow tables)
```

## Cost Protection

- **After testing, ALWAYS run `.\teardown.ps1`** (stops/deletes Dataflow job, pauses/deletes Datastream stream, stops or deletes Cloud SQL instance).
- Cloud Spanner `thales-migration-dev` is on the 90-day **Free Trial** (`$0`, `REMOVE_AFTER_GRACE_PERIOD`, expires `2027-03-23`).
- `teardown.ps1` **never** deletes your Spanner instance or databases.

## Scripts

1. `teardown.ps1` — Pause/stop/delete paid Datastream, Dataflow, and Cloud SQL resources immediately after testing.
2. `setup_gcs_pubsub.ps1` — Create regional staging bucket, Pub/Sub topic/subscription, and GCS notification.
3. `launch_dataflow.ps1` — Launch the `Cloud_Datastream_to_Spanner` Dataflow Flex Template (`n1-standard-1`, Streaming Engine).
