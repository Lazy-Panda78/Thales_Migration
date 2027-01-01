"""Standalone background worker process (runs in the `worker` Docker container).

Polls the control-plane PostgreSQL `jobs` table using FOR UPDATE SKIP LOCKED, executes agents,
runs continuous `cdc_sync` jobs on managed background threads so validation/cutover jobs are
never blocked, and reclaims stale jobs from crashed workers.
"""
from __future__ import annotations

import logging
import os
import signal
import socket
import threading
import time

from app.config import get_settings
from app.db import create_all, session_scope
from app.models import Job
from app.orchestration.jobs import claim_next_job, execute_job, reclaim_stale_jobs, requeue_after_shutdown

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger("worker")

_shutdown = False


def _handle_signal(signum, _frame):
    global _shutdown
    log.info("Received signal %s; finishing current job then exiting...", signum)
    _shutdown = True


def _run_background_job(job_id: str, active_threads: dict[str, threading.Thread], lock: threading.Lock) -> None:
    try:
        execute_job(job_id)
        log.info("Background job %s finished", job_id)
    except Exception as exc:  # noqa: BLE001
        log.error("Background job %s failed: %s", job_id, exc)
    finally:
        with lock:
            active_threads.pop(job_id, None)


def run_worker() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    cfg = get_settings()
    create_all()
    worker_id = f"{socket.gethostname()}-{os.getpid()}"
    log.info("Migration worker %s started (poll=%.1fs)", worker_id, cfg.worker_poll_interval)

    bg_threads: dict[str, threading.Thread] = {}
    bg_lock = threading.Lock()

    last_reclaim = 0.0
    while not _shutdown:
        now = time.monotonic()
        if now - last_reclaim >= 30.0:
            try:
                with session_scope() as s:
                    reclaimed = reclaim_stale_jobs(s)
                    if reclaimed:
                        log.warning("Reclaimed %d stale job(s)", reclaimed)
            except Exception as exc:  # noqa: BLE001
                log.error("Stale-job reclaim error: %s", exc)
            last_reclaim = now

        claimed_id: str | None = None
        claimed_type: str | None = None
        try:
            with session_scope() as s:
                job = claim_next_job(s, worker_id)
                if job is not None:
                    claimed_id = job.id
                    claimed_type = job.type
                    log.info("Claimed job %s (%s) for migration %s", job.id, job.type, job.migration_id)
        except Exception as exc:  # noqa: BLE001
            log.error("Job poll error: %s", exc)
            time.sleep(cfg.worker_poll_interval)
            continue

        if claimed_id is None:
            time.sleep(cfg.worker_poll_interval)
            continue

        # Continuous CDC streams run in a background thread so other jobs (validation, discovery) keep flowing
        if claimed_type == "cdc_sync":
            t = threading.Thread(
                target=_run_background_job,
                args=(claimed_id, bg_threads, bg_lock),
                name=f"cdc-{claimed_id}",
                daemon=True,
            )
            with bg_lock:
                bg_threads[claimed_id] = t
            t.start()
            continue

        try:
            execute_job(claimed_id)
            log.info("Job %s completed", claimed_id)
        except Exception as exc:  # noqa: BLE001
            log.error("Job %s failed: %s", claimed_id, exc)

    # Gracefully signal any background CDC jobs owned by this worker to stop and checkpoint
    with bg_lock:
        running_ids = list(bg_threads.keys())
        running_threads = list(bg_threads.values())
    if running_ids:
        log.info("Signalling %d background CDC job(s) to stop cleanly...", len(running_ids))
        ours: list[str] = []
        try:
            with session_scope() as s:
                for jid in running_ids:
                    j = s.get(Job, jid)
                    if j and j.status == "running" and not j.stop_requested:
                        j.stop_requested = True
                        ours.append(jid)
        except Exception as exc:  # noqa: BLE001
            log.error("Failed signalling CDC shutdown: %s", exc)
        for t in running_threads:
            t.join(timeout=10.0)
        try:
            with session_scope() as s:
                log.info("Returned %d CDC job(s) to the queue", requeue_after_shutdown(s, ours))
        except Exception as exc:  # noqa: BLE001
            log.error("Could not return CDC jobs to the queue: %s", exc)

    log.info("Worker %s stopped cleanly.", worker_id)


if __name__ == "__main__":
    run_worker()
