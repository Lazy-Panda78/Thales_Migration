# Cutover & Recovery Runbook

## 1. Pre-Cutover Readiness Checklist
Run `GET /api/migrations/{id}/cutover/readiness` (or open Tab **6. Cutover & Rollback** in the dashboard).

### Automated Gates
1. **Target Schema Verified**: Approved GoogleSQL DDL deployed and verified against Spanner `INFORMATION_SCHEMA`.
2. **Bulk Migration Complete**: All tables finished with 0 failed checkpoints (or pre-loaded data verified).
3. **Multi-Level Validation Passed & Fresh**: Row counts, `SUM`/`MIN`/`MAX`/`COUNT` aggregates, chunked SHA-256 hashes, samples, and FK orphan checks all pass with 0 discrepancies within `VALIDATION_MAX_AGE_MINUTES`.
4. **CDC Caught Up** *(enforced when `CDC_REQUIRED_FOR_CUTOVER=true`)*: Heartbeat fresh, `lag_seconds <= CDC_MAX_LAG_SECONDS`, `dlq_count == 0`.
   With managed CDC this gate is replaced by **Cutover Preparation** (always required): `POST /cutover/prepare` has applied every change, paused the stream and compared all rows, and nothing changed since. See [MANAGED_CDC.md](MANAGED_CDC.md).
5. **No Active Jobs**: No conflicting bulk or validation jobs queued/running.

### Operator Manual Gates (`PATCH /api/migrations/{id}/cutover/checklist/{key}`)
- `maintenance_window_announced`
- `app_config_prepared`
- `spanner_writes_guarded`
- `rollback_plan_reviewed`

## 2. Cutover Execution Sequence
1. Freeze/restrict writes to MySQL (either check **Freeze MySQL (`read_only=ON`)** or stop application writers).
2. Managed CDC: call `POST /api/migrations/{id}/cutover/prepare` with `{"freeze_source": true}` or `{"writes_stopped": true}` and wait for the job. If it fails, replication continues and the reason is in the job and in `GET /cdc/pipeline`. Other sources: wait until CDC has drained to lag `0s` and note the final position.
3. Call `POST /api/migrations/{id}/cutover/approve`. The Cutover Agent:
   - Captures final MySQL binlog position & CDC status.
   - Runs a final frozen-boundary validation (counts + aggregates + FK orphans).
   - Records baseline Cloud Spanner row counts for rollback reconciliation.
   - Transitions state to `CUTOVER_IN_PROGRESS`.
4. Switch application traffic to Cloud Spanner; keep Spanner writes guarded during the initial read-verification observation window and keep MySQL retained in read-only mode.
5. Once application latency, error rates, and correctness pass observation, call `POST /api/migrations/{id}/cutover/complete` → state transitions to `COMPLETED`.

## 3. Rollback & Reconciliation Policy
Because there is **no reverse replication** from Cloud Spanner back to MySQL:
- If Spanner writes were blocked during observation, rollback is clean and lossless.
- Calling `POST /api/migrations/{id}/cutover/rollback` with a mandatory `reason`:
  1. Compares current Spanner table counts against the frozen `baseline_target_counts` captured at cutover start.
  2. Flags `target_writes_detected: true` and lists per-table deltas in `rollback_report.reconciliation` if any writes landed in Spanner.
  3. Optionally restores MySQL write access (`SET GLOBAL read_only = OFF`).
  4. Transitions state to `NEEDS_ATTENTION` and logs an immutable audit event.
- If `safe_clean_rollback` is `true`, switch application traffic back to MySQL immediately. If `false`, reconcile the listed delta tables manually before discarding Spanner data.
