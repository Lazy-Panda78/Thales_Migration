"""Transaction primitives for crash-consistent CDC.

Three independent pieces, none of which knows about the control-plane database:

- ``BinlogTransactionTracker`` decides where a MySQL transaction starts and ends. Only the end of a transaction is a
  safe place to resume: MySQL describes a table once per statement (TABLE_MAP) and then sends any number of row
  events, so a reader that resumes between those row events cannot decode the rest and silently skips it.
- ``RowUnit`` is one planned change to exactly one target key.
- ``TransactionApplier`` writes units to the target in source order, in as few commits as the target limits allow. It
  separates "this row is bad" (isolate the row) from "the target is unavailable" (wait, then stop without skipping).
"""
from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Sequence

from app.connectors.base import Mutation, TargetAdapter
from app.connectors.errors import is_row_level_error, is_transient, retry_call


@dataclass(frozen=True)
class BinlogPosition:
    file: str
    pos: int
    gtid_set: str | None = None


class CdcConsistencyError(RuntimeError):
    """CDC cannot continue without risking lost or invented changes. Never retried automatically."""


class CdcStreamInterrupted(ConnectionError):
    """The binlog connection dropped inside a transaction. Reopening at the last checkpoint is safe."""


class CdcTargetUnavailable(RuntimeError):
    """The target stayed unavailable for the whole outage budget. The checkpoint has not moved."""


class CdcStopRequested(Exception):
    """An operator asked CDC to stop while a write was in progress."""


# ------------------------------------------------------------------------------ transaction boundaries
class BinlogTransactionTracker:
    """State machine over MySQL/MariaDB binlog control events."""

    def __init__(self) -> None:
        self._open = False
        self._xa = False

    @property
    def in_transaction(self) -> bool:
        return self._open

    def on_query(self, sql: str) -> bool:
        """Handle a QUERY event. Returns True when the position after it is a safe checkpoint."""
        stmt = " ".join(sql.split()).rstrip(";").upper()
        if stmt == "BEGIN" or stmt.startswith("START TRANSACTION"):
            self._open = True
            return False
        if stmt.startswith("XA START") or stmt.startswith("XA BEGIN"):
            self._open = self._xa = True
            return False
        if self._open:
            # Statements logged inside a transaction (SAVEPOINT, XA END, ...) do not end it.
            return self._close() if stmt in ("COMMIT", "ROLLBACK") else False
        if stmt in ("COMMIT", "ROLLBACK"):
            raise self._not_at_boundary()
        return True  # DDL and other standalone statements commit implicitly

    def on_begin(self) -> None:
        """MariaDB opens a transaction with a GTID event instead of BEGIN."""
        self._open = True

    def on_rows(self) -> None:
        if not self._open:
            raise self._not_at_boundary()
        if self._xa:
            raise CdcConsistencyError(
                "Row changes inside an XA (two-phase) transaction are not supported: the binlog records them before "
                "the final XA COMMIT or XA ROLLBACK is known."
            )

    def on_commit(self) -> bool:
        """Handle an XID event."""
        if not self._open:
            raise self._not_at_boundary()
        return self._close()

    def on_xa_prepare(self) -> bool:
        return self._close()

    def on_rotate(self, *, artificial: bool) -> bool:
        """Handle a ROTATE event. The server sends an artificial one whenever a connection (re)starts."""
        if self._open:
            raise CdcStreamInterrupted("Binlog connection was re-established inside a transaction")
        return not artificial

    def _close(self) -> bool:
        self._open = self._xa = False
        return True

    @staticmethod
    def _not_at_boundary() -> CdcConsistencyError:
        return CdcConsistencyError(
            "The CDC start position is inside a transaction, so earlier rows of that transaction may be missing. "
            "Checkpoints written before transaction-aware CDC can have this problem. Restart CDC with an explicit "
            "log_file and log_pos at or before the bulk-load boundary."
        )


# ------------------------------------------------------------------------------ planned row changes
@dataclass
class RowUnit:
    """One planned change to one target key. ``mutation`` is None when the source row could not be converted."""

    source_op: str  # INSERT | UPDATE | DELETE
    table: str
    source_pk: list[Any]  # raw source key values, JSON-safe
    mutation: Mutation | None
    error: BaseException | None = None
    row_id: int = 0  # units produced by the same source row share this id
    position: BinlogPosition | None = None

    @property
    def action(self) -> str:
        return self.mutation.kind if self.mutation is not None else "upsert"


@dataclass
class ApplyOutcome:
    applied: list[RowUnit] = field(default_factory=list)
    failed: list[RowUnit] = field(default_factory=list)
    commits: int = 0


def _approx_bytes(values: Sequence[Any]) -> int:
    total = 0
    for v in values:
        total += len(v) * 2 if isinstance(v, str) else len(v) if isinstance(v, (bytes, bytearray)) else 16
    return total


class TransactionApplier:
    """Writes units in source order with bounded commits, row isolation and an outage budget."""

    def __init__(
        self,
        target: TargetAdapter,
        *,
        index_counts: dict[str, int] | None = None,
        max_commit_rows: int = 2000,
        max_mutations: int = 80000,
        max_bytes: int = 50 * 1024 * 1024,
        max_retries: int = 5,
        base_delay: float = 0.5,
        outage_max_seconds: float = 900.0,
        should_stop: Callable[[], bool] | None = None,
        on_retry: Callable[[int, BaseException, float], None] | None = None,
        on_outage: Callable[[BaseException, float], None] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self._target = target
        self._index_counts = {k.lower(): v for k, v in (index_counts or {}).items()}
        self._max_commit_rows = max(1, max_commit_rows)
        self._mutation_budget = max(1, int(max_mutations * 0.85))
        self._max_bytes = max(1, max_bytes)
        self._max_retries = max_retries
        self._base_delay = base_delay
        self._outage_max_seconds = outage_max_seconds
        self._should_stop = should_stop or (lambda: False)
        self._on_retry = on_retry
        self._on_outage = on_outage
        self._sleep = sleep
        self._monotonic = monotonic

    def apply(self, units: Sequence[RowUnit]) -> ApplyOutcome:
        """Apply every unit or raise. Raising means the caller must not advance its checkpoint."""
        out = ApplyOutcome()
        out.failed.extend(u for u in units if u.mutation is None)
        for chunk in self._chunks([u for u in units if u.mutation is not None]):
            self._apply_chunk(chunk, out)
        return out

    # ------------------------------------------------------------------ batching
    def _weight(self, m: Mutation) -> int:
        # Same estimate as the bulk loader: every column, the row itself, and secondary-index maintenance.
        return len(m.columns) + 1 + 3 * self._index_counts.get(m.table.lower(), 0)

    def _chunks(self, units: list[RowUnit]) -> list[list[RowUnit]]:
        chunks: list[list[RowUnit]] = []
        cur: list[RowUnit] = []
        weight = size = 0
        for u in units:
            assert u.mutation is not None
            w, b = self._weight(u.mutation), _approx_bytes(u.mutation.values)
            if cur and (
                len(cur) >= self._max_commit_rows
                or weight + w > self._mutation_budget
                or size + b > self._max_bytes
            ):
                chunks.append(cur)
                cur, weight, size = [], 0, 0
            cur.append(u)
            weight += w
            size += b
        if cur:
            chunks.append(cur)
        return chunks

    def _apply_chunk(self, units: list[RowUnit], out: ApplyOutcome) -> None:
        try:
            self._commit(units)
        except (CdcStopRequested, CdcTargetUnavailable):
            raise
        except Exception as exc:  # noqa: BLE001
            if not is_row_level_error(exc):
                raise
            if len(units) == 1:
                units[0].error = exc
                out.failed.append(units[0])
                return
            # Halve until the offending rows are alone. Left before right keeps source order.
            mid = len(units) // 2
            self._apply_chunk(units[:mid], out)
            self._apply_chunk(units[mid:], out)
            return
        out.commits += 1
        out.applied.extend(units)

    # ------------------------------------------------------------------ outage handling
    def _write(self, units: list[RowUnit]) -> None:
        self._target.apply_mutations([u.mutation for u in units if u.mutation is not None])

    def _commit(self, units: list[RowUnit]) -> None:
        outage_started: float | None = None
        rounds = 0
        while True:
            if self._should_stop():
                raise CdcStopRequested()
            try:
                retry_call(
                    lambda: self._write(units),
                    max_retries=self._max_retries,
                    base_delay=self._base_delay,
                    on_retry=self._on_retry,
                    should_stop=self._should_stop,
                )
                return
            except Exception as exc:  # noqa: BLE001
                if not is_transient(exc):
                    raise
                if self._should_stop():
                    raise CdcStopRequested() from exc
                now = self._monotonic()
                outage_started = now if outage_started is None else outage_started
                elapsed = now - outage_started
                if elapsed >= self._outage_max_seconds:
                    raise CdcTargetUnavailable(
                        f"Target unavailable for more than {self._outage_max_seconds:.0f}s; CDC stopped without "
                        f"skipping changes. Last error: {type(exc).__name__}: {exc}"
                    ) from exc
                if self._on_outage:
                    self._on_outage(exc, elapsed)
                rounds += 1
                self._sleep(outage_delay(rounds, self._base_delay))


def outage_delay(round_no: int, base_delay: float, max_delay: float = 30.0) -> float:
    """Exponential backoff with jitter between outage rounds."""
    return min(max_delay, base_delay * (2 ** min(round_no, 10))) * (0.5 + random.random() / 2)
