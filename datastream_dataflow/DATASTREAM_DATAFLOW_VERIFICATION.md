# Google Cloud Datastream + Dataflow → Cloud Spanner CDC Verification

**Date:** 30 December 2026  
**Project:** `project-e5f241e4-291d-45a2-97c`  
**Region:** `asia-south1` (Mumbai)  
**Target Spanner:** `thales-migration-dev` / `b2b_software_migration` (`FREE_INSTANCE`, `$0`)  
**Git Branch:** `datastream-cdc`

---

## Architecture Verified

```text
Cloud SQL MySQL 8.0 (thales-mysql-cdc-src, db-f1-micro, binlog=ROW/full, 35.244.8.108)
   → Cloud Datastream (mysql-to-spanner-cdc, CDC-only / --backfill-none, Avro)
   → GCS Staging Bucket (gs://thales-datastream-cdc-project-e5f241e4/mysql-cdc/)
   → Pub/Sub OBJECT_FINALIZE Notification (datastream-cdc-events / datastream-cdc-events-sub)
   → Dataflow Flex Template (Cloud_Datastream_to_Spanner, e2-standard-4, Streaming Engine)
   → Cloud Spanner (b2b_software_migration + 4 auto-created shadow tables)
```

---

## End-to-End Verification Proof

Test queries executed in Cloud SQL Studio against `b2b_software_migration.customers` (`customer_id = 9999998`):
1. `INSERT` (`Mumbai`, `credit_limit = 600000.00`)
2. `UPDATE` (`Hyderabad`, `credit_limit = 850000.00`)
3. `DELETE` (`WHERE customer_id = 9999998`)

### Verified Outputs
- **Dataflow Job:** `datastream-to-spanner-cdc-20261230-203811` (`2026-12-30_07_08_14-977548453238436343`) reached `JOB_STATE_RUNNING` with **0 errors**.
- **Spanner Shadow Tables Auto-Created:** `shadow_customers`, `shadow_features`, `shadow_orders`, `shadow_products`.
- **3 Avro CDC Files Emitted by Datastream to GCS:**
  - `2026-12-30T16:11:03Z` — `.../16/10/e7f2378f107e462d8121d488794e45ba_mysql-cdc-binlog_00000000_0_0.avro` (`2,752` bytes)
  - `2026-12-30T16:11:47Z` — `.../16/11/e88520af8b364759b7762f81da72e51e_mysql-cdc-binlog_00000000_0_0.avro` (`2,762` bytes)
  - `2026-12-30T16:12:06Z` — `.../16/12/8ab396654bf34fe2ba6ec448b21986e7_mysql-cdc-binlog_00000000_0_0.avro` (`2,757` bytes)
- **Dead-Letter Queue (`dlq/`):** Empty (**0 failed records**).
- **Target Spanner `customers WHERE customer_id = 9999998`:** `0 rows` (final `DELETE` replicated cleanly).
- **Target Spanner `shadow_customers` Proof:**
  ```text
  customer_id  timestamp   log_file          log_position
  9999998      1798647125  mysql-bin.000001  8506
  ```

---

## Issues Encountered & Resolved

| Issue | Root Cause | Resolution |
|---|---|---|
| Cloud SQL `binlog_row_image: FULL` rejected | Cloud SQL expects lowercase `full` | Updated `create_cloudsql_source.ps1` to `binlog_row_image=full` |
| Datastream stream creation said profiles did not exist | Profile creation is asynchronous | Updated `create_datastream.ps1` to poll operations until `done: true` |
| Dataflow launch failed (`Failed to read result file`) | Default Compute Engine SA had zero IAM roles | Added `setup_iam.ps1` granting least-privilege Dataflow/Spanner/PubSub/Datastream/Logging/GCS roles + Datastream SA bucket write access |
| Dataflow rejected `n1-standard-1` | Template enforces minimum 4 vCPUs | Switched worker machine type to 4-vCPU |
| `ZONE_RESOURCE_POOL_EXHAUSTED` for `n1-standard-4` | Temporary N1 capacity stockout in `asia-south1-a/b` | Switched `launch_dataflow.ps1` to `e2-standard-4` |
| Cloud SQL Studio blocked `'root'@'%'` | Security restriction in Cloud SQL Studio | Authenticated with dedicated `datastream` MySQL user |

---

## Cost-Protection Cleanup

Executed immediately after verification via:
```powershell
.\teardown.ps1 -DeleteCloudSql -DeleteDatastream
```
- Dataflow streaming job **cancelled**.
- Datastream stream `mysql-to-spanner-cdc` **paused & deleted**.
- Temporary Cloud SQL instance `thales-mysql-cdc-src` **deleted** (avoids idle compute & disk charges).
- Cloud Spanner `thales-migration-dev` (`b2b_software_migration`, `thales_tool_demo`) **untouched** (`$0` 90-day Free Trial).
