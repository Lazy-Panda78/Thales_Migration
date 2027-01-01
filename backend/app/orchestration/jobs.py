"""Job queue, atomic worker claiming, heartbeat & agent dispatcher."""
from __future__ import annotations

import threading
import time
import traceback
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.agents.bulk_loader import BulkMigrationAgent
from app.agents.cdc_agent import NOT_CONFIGURED, CDCAgent
from app.agents.cdc_replay import DeadLetterReplayAgent
from app.agents.compatibility import CompatibilityAgent
from app.agents.ddl_transformer import DDLTransformerAgent
from app.agents.schema_deployer import SchemaDeployerAgent
from app.agents.schema_discovery import SchemaDiscoveryAgent
from app.agents.validator import ValidationAgent
from app.config import get_settings
from app.connectors.factory import make_source, make_target, uses_managed_cdc
from app.db import session_scope
from app.models import BulkCheckpoint, BulkTableProgress, Job, Migration, utcnow
from app.orchestration.state_machine import InvalidStateTransition, transition
from app.schemas.inventory import SchemaInventory
from app.services import cdc_managed
from app.services.cdc_monitor import get_cdc_status
from app.services.events import latest_artifact, log_event, save_artifact

JOB_TYPES = {
    "discover_schema",
    "assess_compatibility",
    "generate_ddl",
    "deploy_schema",
    "bulk_migration",
    "cdc_sync",
    "cdc_replay_dlq",
    "cutover_prepare",
    "validate",
}

# Jobs that apply source changes to the target. Only one may write to a migration at a time.
CDC_WRITER_JOBS = ("cdc_sync", "cdc_replay_dlq")


def enqueue_job(
    session: Session,
    migration_id: str,
    job_type: str,
    params: dict[str, Any] | None = None,
    requested_by: str = "operator",
) -> Job:
    if job_type not in JOB_TYPES:
        raise ValueError(f"Unknown job type '{job_type}'")
    job = Job(
        migration_id=migration_id,
        type=job_type,
        status="queued",
        params=params or {},
        requested_by=requested_by,
        max_attempts=get_settings().job_max_attempts,
    )
    session.add(job)
    session.flush()
    log_event(migration_id, "INFO", "orchestrator", f"Enqueued job {job.id} ({job_type})", job_id=job.id, session=session)
    return job


def claim_next_job(session: Session, worker_id: str) -> Job | None:
    """Atomically claim the oldest queued job using FOR UPDATE SKIP LOCKED on PostgreSQL."""
    stmt = select(Job).where(Job.status == "queued").order_by(Job.created_at.asc()).limit(1)
    dialect = session.bind.dialect.name if session.bind is not None else ""
    if dialect == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)
    job = session.scalar(stmt)
    if job is None:
        return None
    now = utcnow()
    job.status = "running"
    job.worker_id = worker_id
    job.attempts += 1
    job.started_at = now
    job.heartbeat_at = now
    session.flush()
    return job


def reclaim_stale_jobs(session: Session) -> int:
    cutoff = utcnow() - timedelta(seconds=get_settings().job_stale_after_seconds)
    stale = list(
        session.scalars(
            select(Job).where(Job.status == "running", Job.heartbeat_at < cutoff)
        )
    )
    count = 0
    for job in stale:
        if job.attempts < job.max_attempts:
            job.status = "queued"
            job.worker_id = None
            job.error = f"Reclaimed after worker heartbeat timeout (attempt {job.attempts})"
        else:
            job.status = "failed"
            job.finished_at = utcnow()
            job.error = "Exceeded max attempts after worker crash/timeout"
        log_event(job.migration_id, "WARNING", "worker", f"Reclaimed stale job {job.id} -> {job.status}", job_id=job.id, session=session)
        count += 1
    return count


def reclaim_stale_inline_jobs(session: Session, *, on_startup: bool = False) -> list[str]:
    """Recover orphaned inline jobs left in 'running'/'queued' after a container restart or deploy.

    Returns a list of newly enqueued `cdc_sync` job IDs to dispatch if a migration was actively in CDC_RUNNING.
    """
    cfg = get_settings()
    if cfg.execution_mode != "inline":
        return []

    stmt = select(Job).where(Job.worker_id.is_(None), Job.status.in_(["queued", "running"]))
    if not on_startup:
        cutoff = utcnow() - timedelta(seconds=max(90, cfg.job_stale_after_seconds))
        stmt = stmt.where(Job.heartbeat_at < cutoff)

    orphans = list(session.scalars(stmt))
    if not orphans:
        return []

    now = utcnow()
    resume_cdc_migs: set[str] = set()
    touched_bulk_migs: set[str] = set()

    for job in orphans:
        if job.type == "cdc_sync":
            job.status = "stopped"
            job.finished_at = now
            job.error = "Interrupted by server restart — auto-resumed" if on_startup else "Reclaimed stale inline CDC job"
            mig = session.get(Migration, job.migration_id)
            if on_startup and mig is not None and mig.state == "CDC_RUNNING":
                resume_cdc_migs.add(mig.id)
        else:
            job.status = "failed"
            job.finished_at = now
            job.error = (
                "Interrupted by server restart — click Start/Resume to continue cleanly from checkpoint"
                if on_startup
                else "Reclaimed stale inline job (heartbeat timeout)"
            )
            if job.type == "bulk_migration":
                touched_bulk_migs.add(job.migration_id)
            mig = session.get(Migration, job.migration_id)
            if mig is not None and mig.state in ("BULK_MIGRATION_RUNNING", "VALIDATION_RUNNING"):
                transition(
                    session,
                    mig,
                    "PAUSED",
                    actor="system",
                    reason=f"Recovered orphaned {job.type} job {job.id} after restart",
                    force=True,
                )
        log_event(
            job.migration_id,
            "WARNING",
            "orchestrator",
            f"Recovered orphaned inline job {job.id} ({job.type}) -> {job.status}",
            job_id=job.id,
            session=session,
        )

    for mid in touched_bulk_migs:
        for tp in session.scalars(
            select(BulkTableProgress).where(BulkTableProgress.migration_id == mid, BulkTableProgress.status == "running")
        ):
            tp.status = "paused"
        for cp in session.scalars(
            select(BulkCheckpoint).where(BulkCheckpoint.migration_id == mid, BulkCheckpoint.status == "running")
        ):
            cp.status = "paused"

    new_cdc_ids: list[str] = []
    for mid in sorted(resume_cdc_migs):
        cdc_job = enqueue_job(
            session,
            mid,
            "cdc_sync",
            params={"from_current": False, "dry_run": False},
            requested_by="auto-cdc-recovery",
        )
        new_cdc_ids.append(cdc_job.id)
    return new_cdc_ids


def request_stop_active_jobs(session: Session, migration_id: str) -> int:
    active = list(
        session.scalars(
            select(Job).where(Job.migration_id == migration_id, Job.status.in_(["queued", "running"]))
        )
    )
    for j in active:
        j.stop_requested = True
        if j.status == "queued":
            j.status = "cancelled"
            j.finished_at = utcnow()
    return len(active)


def _is_stop_requested(job_id: str) -> bool:
    with session_scope() as s:
        j = s.get(Job, job_id)
        return bool(j and j.stop_requested)


def _wait_for_cdc_writers(
    migration_id: str, job_id: str, should_stop: Callable[[], bool], timeout: float = 60.0
) -> None:
    """Wait until CDC jobs that started before this one have finished writing.

    Stopping CDC is asynchronous: its last commit can land after the stop request. If a second writer started in that
    window, the late commit could overwrite a newer value on the target.
    """
    deadline = time.monotonic() + timeout
    while True:
        alive_since = utcnow() - timedelta(seconds=get_settings().job_stale_after_seconds)
        with session_scope() as s:
            me = s.get(Job, job_id)
            started = me.started_at if me is not None else None
            blocker = s.scalar(
                select(Job.id).where(
                    Job.migration_id == migration_id,
                    Job.id != job_id,
                    Job.type.in_(CDC_WRITER_JOBS),
                    Job.status == "running",
                    Job.started_at <= started,
                    Job.heartbeat_at >= alive_since,  # a crashed worker no longer writes
                )
            )
        if blocker is None or should_stop():
            return
        if time.monotonic() >= deadline:
            raise InvalidStateTransition(f"CDC job {blocker} is still running; stop it and try again.")
        time.sleep(0.2)


def _heartbeat_loop(job_id: str, stop_ev: threading.Event) -> None:
    interval = max(1.0, get_settings().worker_heartbeat_interval)
    while not stop_ev.wait(interval):
        try:
            with session_scope() as s:
                j = s.get(Job, job_id)
                if j and j.status == "running":
                    j.heartbeat_at = utcnow()
        except Exception:  # noqa: BLE001
            pass


def execute_job(job_id: str) -> dict[str, Any]:
    """Execute a claimed (or inline) job end-to-end, updating state machine and artifacts."""
    with session_scope() as s:
        job = s.get(Job, job_id)
        if job is None:
            raise ValueError(f"Job {job_id} not found")
        if job.status == "queued":
            job.status = "running"
            job.started_at = utcnow()
            job.heartbeat_at = utcnow()
            job.attempts += 1
        migration = s.get(Migration, job.migration_id)
        if migration is None:
            raise ValueError(f"Migration {job.migration_id} not found")
        job_type = job.type
        params = dict(job.params or {})
        migration_id = migration.id
        mig_options = {
            **dict(migration.options or {}),
            "source_database": migration.source_database,
            "target_instance": migration.target_instance,
            "target_database": migration.target_database,
        }
        actor = job.requested_by

    stop_hb = threading.Event()
    hb_thread = threading.Thread(target=_heartbeat_loop, args=(job_id, stop_hb), daemon=True)
    hb_thread.start()

    try:
        result = _dispatch(migration_id, job_id, job_type, params, mig_options, actor)
        with session_scope() as s:
            job = s.get(Job, job_id)
            if job:
                if result.get("paused"):
                    job.status = "paused"
                elif result.get("stopped_by_request"):
                    job.status = "stopped"
                else:
                    job.status = "completed"
                job.result = result
                job.finished_at = utcnow()
        return result
    except Exception as exc:  # noqa: BLE001
        tb = traceback.format_exc(limit=8)
        with session_scope() as s:
            job = s.get(Job, job_id)
            if job:
                job.status = "failed"
                job.error = f"{type(exc).__name__}: {exc}"
                job.finished_at = utcnow()
            mig = s.get(Migration, migration_id)
            # Do not corrupt an actively running migration when a duplicate/conflicting job fails precondition
            # and a failed dead-letter replay or cutover preparation leaves the migration as it was.
            if (
                mig
                and mig.state != "COMPLETED"
                and job_type not in ("cdc_replay_dlq", "cutover_prepare")
                and not isinstance(exc, InvalidStateTransition)
            ):
                transition(s, mig, "FAILED", actor="worker", reason=f"{job_type}: {exc}", force=True)
            log_event(
                migration_id, "ERROR", job_type, f"Job {job_id} failed: {exc}",
                job_id=job_id, data={"traceback": tb}, session=s,
            )
        raise
    finally:
        stop_hb.set()


def _replicated_schema(session: Session, migration_id: str) -> dict[str, Any] | None:
    """The approved schema. A newer draft may describe columns that the target does not have yet."""
    art = latest_artifact(session, migration_id, "ddl", status="approved") or latest_artifact(session, migration_id, "ddl")
    return dict(art.content) if art is not None else None


def requeue_after_shutdown(session: Session, job_ids: list[str]) -> int:
    """Hand CDC jobs that this worker stopped for its own shutdown to the next worker."""
    count = 0
    for job in session.scalars(select(Job).where(Job.id.in_(job_ids))):
        if job.status not in ("running", "stopped"):
            continue
        if job.status == "stopped":
            job.status, job.worker_id, job.finished_at, job.attempts = "queued", None, None, 0
        job.stop_requested = False  # a job still marked as running is reclaimed once its heartbeat is old
        count += 1
    return count


def _dispatch(
    migration_id: str,
    job_id: str,
    job_type: str,
    params: dict[str, Any],
    mig_options: dict[str, Any],
    actor: str,
) -> dict[str, Any]:
    if job_type == "discover_schema":
        ddl_text = params.get("ddl_text")
        agent = SchemaDiscoveryAgent()
        if ddl_text:
            inv = agent.discover_from_ddl(
                ddl_text,
                database=mig_options["source_database"],
                dialect=params.get("dialect") or "mysql",
            )
        else:
            src = make_source(mig_options)
            try:
                inv = agent.discover(
                    src,
                    database=mig_options["source_database"],
                    include_tables=params.get("include_tables"),
                    exclude_tables=params.get("exclude_tables"),
                    exact_counts=bool(params.get("exact_counts", False)),
                )
            finally:
                src.close()

        comp = CompatibilityAgent().assess(inv, options=mig_options)
        with session_scope() as s:
            inv_art = save_artifact(s, migration_id, "schema_inventory", inv.model_dump(), status="final", job_id=job_id)
            comp_art = save_artifact(s, migration_id, "compatibility_report", comp, status="draft", job_id=job_id)
            mig = s.get(Migration, migration_id)
            assert mig is not None
            transition(s, mig, "SCHEMA_DISCOVERED", actor=actor, reason=f"{len(inv.tables)} tables discovered")
            transition(s, mig, "COMPATIBILITY_ASSESSED", actor=actor, reason=f"overall={comp['overall_classification']}")
        return {
            "inventory_version": inv_art.version,
            "compatibility_version": comp_art.version,
            "tables": len(inv.tables),
            "overall_classification": comp["overall_classification"],
            "summary": comp["summary"],
        }

    if job_type == "assess_compatibility":
        with session_scope() as s:
            inv_art = latest_artifact(s, migration_id, "schema_inventory")
            if inv_art is None:
                raise ValueError("Discover schema before running compatibility assessment.")
            inv = SchemaInventory.model_validate(inv_art.content)
        comp = CompatibilityAgent().assess(inv, options={**mig_options, **params})
        with session_scope() as s:
            comp_art = save_artifact(s, migration_id, "compatibility_report", comp, status="draft", job_id=job_id)
            mig = s.get(Migration, migration_id)
            assert mig is not None
            transition(s, mig, "COMPATIBILITY_ASSESSED", actor=actor, reason=f"overall={comp['overall_classification']}")
        return {"compatibility_version": comp_art.version, "summary": comp["summary"]}

    if job_type == "generate_ddl":
        with session_scope() as s:
            inv_art = latest_artifact(s, migration_id, "schema_inventory")
            if inv_art is None:
                raise ValueError("Discover schema before generating DDL.")
            inv = SchemaInventory.model_validate(inv_art.content)
        ddl = DDLTransformerAgent().transform(inv, options={**mig_options, **params})
        with session_scope() as s:
            ddl_art = save_artifact(s, migration_id, "ddl", ddl, status="draft", job_id=job_id)
            mig = s.get(Migration, migration_id)
            assert mig is not None
            transition(s, mig, "DDL_REVIEWED", actor=actor, reason=f"v{ddl_art.version} generated")
        return {"ddl_version": ddl_art.version, "checksum": ddl["checksum"], "summary": ddl["summary"]}

    if job_type == "deploy_schema":
        with session_scope() as s:
            ddl_art = latest_artifact(s, migration_id, "ddl", status="approved") or latest_artifact(s, migration_id, "ddl")
            if ddl_art is None:
                raise ValueError("Generate DDL before deploying schema.")
            if ddl_art.status != "approved" and not params.get("auto_approve", False):
                raise ValueError("DDL artifact must be approved before deployment (or pass auto_approve=true).")
            ddl_content = dict(ddl_art.content)
        target = make_target(mig_options)
        try:
            res = SchemaDeployerAgent().deploy(
                target,
                ddl_content,
                dry_run=bool(params.get("dry_run", False)),
                defer_indexes=bool(params.get("defer_indexes", False)),
            )
        finally:
            target.close()
        with session_scope() as s:
            art = save_artifact(s, migration_id, "schema_deployment", res, status="final", job_id=job_id)
            if not res["dry_run"] and res["verified"]:
                mig = s.get(Migration, migration_id)
                assert mig is not None
                reason = f"applied={res['applied_count']}, existing={res['already_present_count']}"
                if res.get("deferred_indexes_count"):
                    reason += f", deferred_indexes={res['deferred_indexes_count']}"
                transition(s, mig, "TARGET_SCHEMA_READY", actor=actor, reason=reason)
        return {"deployment_version": art.version, **res}

    if job_type == "bulk_migration":
        _wait_for_cdc_writers(migration_id, job_id, lambda: _is_stop_requested(job_id))
        with session_scope() as s:
            ddl_art = latest_artifact(s, migration_id, "ddl")
            if ddl_art is None:
                raise ValueError("DDL artifact required before starting bulk migration.")
            ddl_content = dict(ddl_art.content)
            dep_art = latest_artifact(s, migration_id, "schema_deployment")
            has_deferred_indexes = bool(dep_art and (dep_art.content or {}).get("deferred_indexes_count", 0) > 0)
            mig = s.get(Migration, migration_id)
            assert mig is not None
            transition(s, mig, "BULK_MIGRATION_RUNNING", actor=actor, reason="bulk migration started")

        should_stop = lambda: _is_stop_requested(job_id)  # noqa: E731
        reset = bool(params.get("reset_checkpoints", False))
        replicable = cdc_managed.before_bulk_load(
            migration_id, mig_options, ddl_content, full_reload=reset and not params.get("tables"), should_stop=should_stop
        )
        target = make_target(mig_options)
        deferred_applied = 0
        try:
            res = BulkMigrationAgent().run(
                migration_id,
                ddl_content,
                target,
                source_options=mig_options,
                job_id=job_id,
                tables_filter=params.get("tables"),
                batch_size=params.get("batch_size"),
                fetch_size=params.get("fetch_size"),
                workers=params.get("workers"),
                partitions_per_table=params.get("partitions_per_table"),
                reset_checkpoints=reset,
                remove_extra_rows=bool(params.get("remove_extra_rows", False)),
                should_stop=should_stop,
            )
            # Two-phase Fast Bulk Mode: automatically build deferred secondary indexes now that rows are loaded
            if not res.get("paused") and has_deferred_indexes:
                log_event(
                    migration_id,
                    "INFO",
                    "schema_deployer",
                    "Bulk load finished — automatically deploying deferred secondary indexes on Cloud Spanner...",
                    job_id=job_id,
                )
                idx_dep = SchemaDeployerAgent().deploy(target, ddl_content, dry_run=False, defer_indexes=False)
                deferred_applied = idx_dep["applied_count"]
                res["deferred_indexes_applied"] = deferred_applied
                with session_scope() as s:
                    save_artifact(s, migration_id, "schema_deployment", idx_dep, status="final", job_id=job_id)
                log_event(
                    migration_id,
                    "INFO",
                    "schema_deployer",
                    f"Deployed {deferred_applied} deferred secondary index(es) cleanly.",
                    job_id=job_id,
                )
        finally:
            target.close()

        auto_cdc_job_id: str | None = None
        with session_scope() as s:
            save_artifact(s, migration_id, "bulk_summary", res, status="final", job_id=job_id)
            mig = s.get(Migration, migration_id)
            assert mig is not None
            if res.get("paused"):
                transition(s, mig, "PAUSED", actor=actor, reason="bulk migration paused at checkpoint")
            else:
                transition(s, mig, "BULK_MIGRATION_COMPLETE", actor=actor, reason=f"{res['rows_copied_this_run']} rows")
                if params.get("auto_cdc") and not replicable:
                    log_event(
                        migration_id, "WARNING", "orchestrator", f"CDC was not started. {NOT_CONFIGURED}",
                        job_id=job_id, session=s,
                    )
                elif params.get("auto_cdc"):
                    existing_cdc = s.scalar(
                        select(Job).where(
                            Job.migration_id == migration_id,
                            Job.type == "cdc_sync",
                            Job.status.in_(["queued", "running"]),
                            Job.stop_requested.is_(False),
                        )
                    )
                    if existing_cdc is None:
                        cdc_job = enqueue_job(
                            s,
                            migration_id,
                            "cdc_sync",
                            params={"from_current": False, "dry_run": False},
                            requested_by="auto-cdc",
                        )
                        auto_cdc_job_id = cdc_job.id
                        log_event(
                            migration_id,
                            "INFO",
                            "orchestrator",
                            f"Bulk load complete — automatically triggered continuous CDC job {cdc_job.id}.",
                            job_id=job_id,
                            session=s,
                        )
        if auto_cdc_job_id:
            res["auto_cdc_job_id"] = auto_cdc_job_id
            dispatch_if_inline(auto_cdc_job_id)
        return res

    if job_type == "cdc_replay_dlq":
        with session_scope() as s:
            ddl_content = _replicated_schema(s, migration_id)
        _wait_for_cdc_writers(migration_id, job_id, lambda: _is_stop_requested(job_id))
        src = make_source(mig_options)
        tgt = make_target(mig_options)
        try:
            return DeadLetterReplayAgent().run(
                migration_id,
                ddl_content,
                src,
                tgt,
                ids=params.get("ids"),
                actor=actor,
                job_id=job_id,
                should_stop=lambda: _is_stop_requested(job_id),
            )
        finally:
            src.close()
            tgt.close()

    if job_type == "cdc_sync":
        _wait_for_cdc_writers(migration_id, job_id, lambda: _is_stop_requested(job_id))
        with session_scope() as s:
            ddl_content = _replicated_schema(s, migration_id)
            mig = s.get(Migration, migration_id)
            assert mig is not None
            if mig.state not in ("CDC_RUNNING", "CUTOVER_IN_PROGRESS", "COMPLETED"):
                transition(s, mig, "CDC_RUNNING", actor=actor, reason="CDC started")

        src = make_source(mig_options)
        tgt = make_target(mig_options)
        try:
            if uses_managed_cdc(src):
                return cdc_managed.run_consumer(
                    migration_id, mig_options, ddl_content, src, tgt, params=params, job_id=job_id,
                    should_stop=lambda: _is_stop_requested(job_id),
                )
            res = CDCAgent().run(
                tgt,
                src,
                migration_id=migration_id,
                ddl_artifact=ddl_content,
                job_id=job_id,
                server_id=params.get("server_id"),
                from_current=bool(params.get("from_current", False)),
                log_file=params.get("log_file"),
                log_pos=params.get("log_pos"),
                tables_filter=params.get("tables"),
                max_events=params.get("max_events"),
                dry_run=bool(params.get("dry_run", False)),
                checkpoint_file=params.get("checkpoint_file"),
                should_stop=lambda: _is_stop_requested(job_id),
            )
        finally:
            src.close()
            tgt.close()

        with session_scope() as s:
            save_artifact(s, migration_id, "cdc_summary", res, status="final", job_id=job_id)
        return res

    if job_type == "cutover_prepare":
        with session_scope() as s:
            ddl_content = _replicated_schema(s, migration_id)
        res = cdc_managed.prepare_cutover(
            migration_id, mig_options, ddl_content, params=params, job_id=job_id,
            should_stop=lambda: _is_stop_requested(job_id),
        )
        with session_scope() as s:
            mig = s.get(Migration, migration_id)
            assert mig is not None
            transition(s, mig, "CUTOVER_READY", actor=actor, reason="all changes applied and validated")
        return res

    if job_type == "validate":
        with session_scope() as s:
            ddl_art = latest_artifact(s, migration_id, "ddl")
            if ddl_art is None:
                raise ValueError("DDL artifact required before running validation.")
            ddl_content = dict(ddl_art.content)
            mig = s.get(Migration, migration_id)
            assert mig is not None
            prev_state = mig.state
            transition(s, mig, "VALIDATION_RUNNING", actor=actor, reason="validation started")

        src = make_source(mig_options)
        tgt = make_target(mig_options)
        try:
            report = ValidationAgent().run(
                migration_id,
                ddl_content,
                src,
                tgt,
                source_options=mig_options,
                checks=params.get("checks"),
                tables_filter=params.get("tables"),
                sample_size=params.get("sample_size"),
                hash_chunk_size=params.get("hash_chunk_size"),
                hash_workers=params.get("hash_workers"),
                job_id=job_id,
            )
        finally:
            src.close()
            tgt.close()

        with session_scope() as s:
            art = save_artifact(s, migration_id, "validation_report", report, status="final", job_id=job_id)
            mig = s.get(Migration, migration_id)
            assert mig is not None
            if report["passed"]:
                cdc = get_cdc_status(s, migration_id)
                cdc_req = bool(mig_options.get("cdc_required_for_cutover", get_settings().cdc_required_for_cutover))
                if cdc_managed.is_managed(s, migration_id):
                    cdc_ok = False  # only the cutover preparation can show that nothing is missing
                else:
                    cdc_ok = (not cdc_req) or (cdc["connected"] and cdc["lag_within_threshold"] and cdc["dlq_count"] == 0)
                next_state = "CUTOVER_READY" if cdc_ok else "CDC_RUNNING"
                transition(s, mig, next_state, actor=actor, reason="validation passed")
            else:
                fallback = prev_state if prev_state in ("BULK_MIGRATION_COMPLETE", "CDC_RUNNING") else "NEEDS_ATTENTION"
                transition(s, mig, fallback, actor=actor, reason=f"validation failed ({report['total_discrepancies']} discrepancies)")
        return {"validation_version": art.version, "passed": report["passed"], "summary": report["summary"], "total_discrepancies": report["total_discrepancies"]}

    raise ValueError(f"Unhandled job type {job_type}")


def dispatch_if_inline(job_id: str) -> None:
    """In inline mode (dev/tests without separate worker container), run the job on a daemon thread."""
    if get_settings().execution_mode == "inline":
        threading.Thread(target=_safe_exec, args=(job_id,), daemon=True).start()


def _safe_exec(job_id: str) -> None:
    try:
        execute_job(job_id)
    except Exception:  # noqa: BLE001  (already recorded on the Job row)
        pass
