"""Runs the managed consumer in its own process and kills that process at a chosen moment.

Usage: python -m tests.integration.crashing_consumer MIGRATION_ID FILES_DIR CRASH_AT before|after|files
CRASH_AT counts target commits (before, after) or state commits that mark files as applied (files); 0 never crashes.
"""
from __future__ import annotations

import os
import sys

from app.agents.cdc_consumer import ManagedCdcConsumer
from app.connectors.datastream_client import LocalStreamControl
from app.connectors.factory import ManagedCdcPipeline
from app.connectors.object_store import LocalObjectStore
from app.db import create_all, init_engine, session_scope
from app.services import cdc_ledger
from app.services.events import latest_artifact
from tests.integration.conftest import make_mysql, make_spanner

CRASH_EXIT = 77


def main() -> None:
    mid, files, crash_at, when = sys.argv[1:5]
    init_engine(os.environ["STATE_DB_URL"])
    create_all()
    target, calls = make_spanner(), [0]

    def dying(real, before):
        def call(*a, **k):
            calls[0] += 1
            crash = calls[0] == int(crash_at)
            if crash and before:
                os._exit(CRASH_EXIT)
            out = real(*a, **k)
            if crash:
                os._exit(CRASH_EXIT)
            return out
        return call

    if when == "files":
        cdc_ledger.mark_applied = dying(cdc_ledger.mark_applied, before=True)
    else:
        target.apply_versioned = dying(target.apply_versioned, before=when == "before")
    with session_scope() as s:
        ddl = dict(latest_artifact(s, mid, "ddl").content)
    pipeline = ManagedCdcPipeline(LocalObjectStore(files), LocalStreamControl(), local=True)
    res = ManagedCdcConsumer(mid, make_mysql(), target, pipeline, ddl).run(until_idle=True)
    print(res["events_applied"], res["commits"], res["dlq_count"], res["parked_keys"])


if __name__ == "__main__":
    main()
