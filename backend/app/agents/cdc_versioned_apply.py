"""Writes unordered, repeated changes so that each target row ends at its newest source version.

Every target key has a version: the source position of the change it reflects. Reading versions, deciding, and writing
rows with their new versions happen in one target transaction. Files may therefore be read twice, in any order, or by two
workers at once without changing the result.
"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from app.agents.cdc_events import SourceOrder
from app.agents.cdc_transactions import ApplyOutcome, RowUnit, TransactionApplier
from app.connectors.base import RowVersion, VersionedMutation

Decision = Literal["apply", "stale", "duplicate", "conflict"]

# Digest of a row that was read back from the source. It settles everything at its position.
FROM_SOURCE = "*"


def decide(stored: RowVersion | None, new: RowVersion) -> Decision:
    if stored is None or (new.seq, new.pos) > (stored.seq, stored.pos):
        return "apply"
    if (new.seq, new.pos) < (stored.seq, stored.pos):
        return "stale"
    if stored.digest in (new.digest, FROM_SOURCE):
        return "duplicate"
    return "apply" if new.digest == FROM_SOURCE else "conflict"


@dataclass
class VersionedUnit(RowUnit):
    key_hash: str = ""
    order: SourceOrder = SourceOrder(0, 0)
    log_file: str = ""
    digest: str = ""
    decision: Decision | None = None


@dataclass
class VersionedOutcome(ApplyOutcome):
    conflicts: list[VersionedUnit] = field(default_factory=list)


class VersionedApplier(TransactionApplier):
    """Reuses commit sizing, row isolation and outage handling; only the write itself is different."""

    _VERSION_WEIGHT = 9  # columns of the version row, plus the row

    def __init__(self, target: Any, scope: str, *, table_rank: dict[str, int], **kw: Any):
        super().__init__(target, **kw)
        self._scope = scope  # versions of different full loads are kept apart
        self._rank = table_rank

    def apply_units(self, units: Sequence[VersionedUnit]) -> VersionedOutcome:
        base = self.apply(sorted(units, key=self._write_order))
        out = VersionedOutcome(failed=base.failed, commits=base.commits)
        for u in base.applied:
            assert isinstance(u, VersionedUnit)
            (out.conflicts if u.decision == "conflict" else out.applied).append(u)
        return out

    def _write_order(self, u: VersionedUnit) -> tuple[int, int]:
        """Deletes first, children before parents; then upserts, parents before children."""
        rank = self._rank.get(u.table, 0)
        return (0, -rank) if u.action == "delete" else (1, rank)

    def _weight(self, m: Any) -> int:
        return super()._weight(m) + self._VERSION_WEIGHT

    def _write(self, units: list[RowUnit]) -> None:
        changes = [
            VersionedMutation(u.key_hash, RowVersion(u.order.seq, u.order.pos, u.digest), u.mutation)  # type: ignore[attr-defined,arg-type]
            for u in units
        ]
        decisions = self._target.apply_versioned(self._scope, changes)
        for u, d in zip(units, decisions, strict=True):
            u.decision = d  # type: ignore[attr-defined]
