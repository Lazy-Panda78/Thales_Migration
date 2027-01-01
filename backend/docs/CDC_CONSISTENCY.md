# Crash-consistent CDC

> MySQL now uses Datastream, see [MANAGED_CDC.md](MANAGED_CDC.md). This document explains the transaction applier, outage
> handling and dead letters, which both paths share, and the checkpoints that the polling reader for the other engines
> still uses. The parts about reading the MySQL binlog describe the removed reader.

How change data capture (CDC) from MySQL to Cloud Spanner keeps every committed change across a stop, crash or outage,
and how to repair rows the target rejects.

## The problem

| Situation | Before | Now |
| :--- | :--- | :--- |
| CDC stops or crashes inside a source transaction | The checkpoint pointed inside the transaction. MySQL sends the table description once per statement, so on resume the remaining row events could not be decoded and were skipped without an error. | The checkpoint only ever points to the end of a transaction. |
| Bulk load is paused, or crashes, and is resumed | The resumed run recorded a newer start position. Changes made in between, to rows already copied, were never applied. | The first position is stored before the first row is copied and kept until a full reload. |
| Spanner is unavailable for longer than the retries | Every row was treated as bad data and the checkpoint moved on. | CDC waits, reports `degraded`, then stops with the checkpoint unmoved. |
| A row is rejected | Kept in memory. After a restart the count was 0 and the cutover gate passed. | Stored in the state database until repaired, replaced by a later change, or discarded by an operator. |
| MySQL uses its default `binlog_row_metadata=MINIMAL` | `ENUM` and `SET` arrived as NULL, large unsigned integers as negative numbers, and binary data stopped CDC. | Values match what bulk load reads. |

## How it works

```
MySQL binlog -> transaction tracker -> buffer -> ordered commit to Spanner -> checkpoint + dead letters
                (BEGIN ... COMMIT)               (one atomic commit)          (one state-database transaction)
```

1. **Read.** `BinlogTransactionTracker` follows transaction events and marks the only positions that are safe to resume from.
2. **Write.** `TransactionApplier` writes a source transaction as one atomic Spanner commit, in source order. When CDC is
   more than `CDC_GROUP_COMMIT_LAG_SECONDS` behind, it combines several whole transactions into one commit.
3. **Checkpoint.** Only then does the position move, in the same state-database transaction as any dead letters.

A crash between steps 2 and 3 repeats the last transactions. Every write is an upsert or a delete by key and is repeated
in the original order, so the target ends in the same state. Delivery is at least once and the result is exactly once.

### Which errors do what

| Error | Reaction |
| :--- | :--- |
| Temporary (unavailable, aborted, timeout) | Retry, then wait up to `CDC_OUTAGE_MAX_SECONDS`, then stop. Nothing is skipped. |
| Bad row (constraint, missing parent, conversion) | The commit is split in halves until the row is alone. That row becomes a dead letter; the others are applied. |
| Anything else (permission, missing table) | Stop at once. It would affect every row. |

### Code

| File | Purpose |
| :--- | :--- |
| `app/agents/cdc_transactions.py` | Transaction tracker and ordered applier. No database access of its own. |
| `app/agents/cdc_binlog_values.py` | Makes binlog values equal to bulk-load values. |
| `app/agents/cdc_agent.py` | Stream, buffering, heartbeats and the main loop. |
| `app/agents/cdc_replay.py` | Dead-letter repair. |
| `app/services/cdc_store.py` | Boundary, checkpoint and dead-letter storage (`cdc_checkpoints`, `cdc_dead_letters`). |

Both tables are created automatically at startup. No existing table changes.

## Dead letters

An entry stores the table, the row's key and the error. It never stores the other column values, because they can be
customer data. Error text returned by Spanner is stored as received and may quote a value.

| Call | Effect |
| :--- | :--- |
| `GET /api/migrations/{id}/cdc/dlq?status=pending` | List entries. |
| `POST /api/migrations/{id}/cdc/dlq/replay` `{"ids": [1, 2]}` | Repair entries, or all pending ones without `ids`. Stop CDC first. |
| `POST /api/migrations/{id}/cdc/dlq/{entry}/discard` `{"reason": "..."}` | Accept the difference. Written to the audit log. |

Replay does not re-run the old change. It reads the current source row by key and copies it, or deletes the target row
when the source row is gone, so it cannot bring back old data. Fix the cause first; an entry that fails again stays
pending. Replay is refused while CDC, a bulk load or validation is running, and once cutover has begun.

## Configuration

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `CDC_MAX_COMMIT_ROWS` | 2000 | Most rows in one Spanner commit. The Spanner mutation and size limits also apply. |
| `CDC_MAX_BUFFERED_ROWS` | 10000 | Larger source transactions are written in several commits, with one checkpoint at the end. |
| `CDC_GROUP_COMMIT_LAG_SECONDS` | 2.0 | Combine transactions only when this far behind. |
| `CDC_GROUP_COMMIT_MAX_SECONDS` | 1.0 | Longest time a finished transaction waits to be combined. |
| `CDC_CHECKPOINT_INTERVAL_SECONDS` | 1.0 | Least time between checkpoint writes. |
| `CDC_OUTAGE_MAX_SECONDS` | 900 | How long to wait for MySQL or Spanner before stopping. |

MySQL must have `binlog_transaction_compression=OFF` and an empty `binlog_row_value_options`. Both are the defaults, and
`GET /cdc/readiness` checks them.

## Upgrading a running migration

- **"The CDC start position is inside a transaction".** Older versions saved such positions. Start CDC once with
  `log_file` and `log_pos` set to the `started_binlog` of the first bulk load. Repeating old changes is safe.
- **"The binlog position before the bulk load is unknown".** Pass an explicit position, reload with
  `reset_checkpoints=true`, or accept the gap with `from_current=true`.
- Afterwards run validation. This version cannot restore changes an older version has already skipped if CDC does not
  start before them.

## Tests

```bash
cd backend
pytest                      # everything that needs no database; the integration tests are skipped
```

The integration tests use a real MySQL binlog and the Cloud Spanner emulator. They create and drop their own database,
connect to MySQL on 127.0.0.1 only, and refuse to run without the emulator. Never point them at a tunnel to a shared server.

```bash
docker run -d --name cdc-mysql -p 127.0.0.1:33077:3306 -e MYSQL_ALLOW_EMPTY_PASSWORD=yes mysql:8.0 \
  --server-id=1 --log-bin=mysql-bin --binlog-format=ROW --gtid-mode=ON --enforce-gtid-consistency=ON
docker run -d --name cdc-spanner -p 127.0.0.1:9010:9010 gcr.io/cloud-spanner-emulator/emulator

export CDC_IT_MYSQL_PORT=33077 SPANNER_EMULATOR_HOST=127.0.0.1:9010     # PowerShell: $env:CDC_IT_MYSQL_PORT = "33077"
pytest tests/integration
```

They kill the CDC process before and after every commit, kill the binlog connection inside a transaction, restart CDC
while the source keeps writing, and compare 22 column types between bulk load and CDC.

## Measurements

One `INSERT` of 1,000 rows, three runs, local MySQL 8.0.46 and the Spanner emulator on one machine:

| | Before | Now |
| :--- | :--- | :--- |
| Spanner commits | 1,000 | 1 |
| Time to apply | 1.22 to 1.26 s | 0.09 to 0.10 s |
| Rows lost after stopping inside the `INSERT` and resuming | 900 | 0 |

The emulator is not a performance reference. Real Spanner has network latency per commit, so times there will differ.

## Limitations

- Verified on MySQL 8.0. The MariaDB handling has unit tests only. Nothing was run against a real Spanner instance.
- A source transaction above the commit limits is written in several commits, so readers of the target can briefly see
  part of it. After a crash it is completed.
- When a row is rejected, the rest of its transaction is still applied.
- An `UPDATE` that changes the primary key is a delete and an insert. If only the insert is rejected, the row is missing
  on the target until its dead letter is resolved.
- CDC stops with an error on XA transactions that touch migrated tables, on compressed transactions, and on schema changes
  that alter the number of columns. Other schema changes during CDC are not detected.
- A JSON column holding the literal `null` arrives as SQL NULL, because the binlog library does not distinguish them.
- Tables without a primary key cannot be replicated by CDC. Their changes become dead letters.
- Non-MySQL sources still use snapshot comparison. They share the applier and dead letters, but not binlog positions.
