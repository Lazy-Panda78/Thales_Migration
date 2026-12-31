"""Runs CDC in its own process and kills that process at a chosen target commit.

Usage: python -m tests.integration.crashing_cdc MIGRATION_ID END_FILE END_POS CRASH_AT_COMMIT before|after
CRASH_AT_COMMIT=0 never crashes. The process exits without any cleanup, like SIGKILL or a lost machine.
"""
from __future__ import annotations

import os
import sys

from app.agents.cdc_agent import CDCAgent
from app.db import create_all, init_engine, session_scope
from app.services import cdc_store
from app.services.events import latest_artifact
from tests.integration.conftest import make_mysql, make_spanner

CRASH_EXIT = 77


def main() -> None:
    mid, end_file, end_pos, crash_at, when = sys.argv[1:6]
    init_engine(os.environ["STATE_DB_URL"])
    create_all()
    source, target = make_mysql(), make_spanner()
    real, calls = target.apply_mutations, [0]

    def apply(mutations):
        calls[0] += 1
        crash = calls[0] == int(crash_at)
        if crash and when == "before":
            os._exit(CRASH_EXIT)
        real(mutations)
        if crash:
            os._exit(CRASH_EXIT)

    target.apply_mutations = apply

    def reached_end() -> bool:
        with session_scope() as s:
            cp = cdc_store.load_checkpoint(s, mid)
        return cp is not None and (cp[0], cp[1]) >= (end_file, int(end_pos))

    with session_scope() as s:
        ddl = dict(latest_artifact(s, mid, "ddl").content)
    res = CDCAgent().run(target, source, migration_id=mid, ddl_artifact=ddl, should_stop=reached_end)
    print(res["events_applied"], res["commits"], res["dlq_count"])


if __name__ == "__main__":
    main()
