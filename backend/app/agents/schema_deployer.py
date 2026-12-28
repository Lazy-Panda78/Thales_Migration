"""Schema Deployment Agent: idempotently deploys approved Spanner DDL (safe when tables already exist)."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.config import get_settings
from app.connectors.base import TargetAdapter


class SchemaDeployerAgent:
    """Applies approved DDL statements to Cloud Spanner, skipping objects that already exist."""

    def deploy(
        self,
        target: TargetAdapter,
        ddl_artifact: dict[str, Any],
        *,
        dry_run: bool = False,
        defer_indexes: bool = False,
        timeout: int | None = None,
    ) -> dict[str, Any]:
        timeout = timeout or get_settings().spanner_ddl_timeout_seconds
        existing_tables = {t.lower() for t in target.list_tables()}
        existing_indexes = {i.lower() for i in target.list_indexes().keys()}

        to_apply: list[dict[str, Any]] = []
        already_present: list[dict[str, Any]] = []
        deferred_indexes: list[dict[str, Any]] = []

        for stmt in ddl_artifact.get("statements", []):
            kind = stmt["kind"]
            name = stmt["name"]
            if kind == "table" and name.lower() in existing_tables:
                already_present.append({"kind": kind, "name": name, "reason": "already exists in target"})
            elif kind == "index" and name.lower() in existing_indexes:
                already_present.append({"kind": kind, "name": name, "reason": "already exists in target"})
            elif kind == "index" and defer_indexes:
                deferred_indexes.append({"kind": kind, "name": name, "reason": "deferred for fast bulk load"})
            else:
                to_apply.append(stmt)

        applied: list[dict[str, Any]] = []
        if not dry_run and to_apply:
            # Apply tables first, then indexes, in a single Spanner DDL batch (faster and atomic in Spanner)
            table_sqls = [s["sql"] for s in to_apply if s["kind"] == "table"]
            index_sqls = [s["sql"] for s in to_apply if s["kind"] == "index"]
            other_sqls = [s["sql"] for s in to_apply if s["kind"] not in ("table", "index")]
            ordered = table_sqls + index_sqls + other_sqls
            target.apply_ddl(ordered, timeout=timeout)
            applied = [{"kind": s["kind"], "name": s["name"]} for s in to_apply]

        # Post-deployment verification against target INFORMATION_SCHEMA
        final_tables = target.list_tables()
        expected_tables = [s["name"] for s in ddl_artifact.get("statements", []) if s["kind"] == "table"]
        missing = [t for t in expected_tables if t not in final_tables] if not dry_run else [s["name"] for s in to_apply if s["kind"] == "table"]

        return {
            "deployed_at": datetime.now(timezone.utc).isoformat(),
            "ddl_checksum": ddl_artifact.get("checksum"),
            "dry_run": dry_run,
            "defer_indexes": defer_indexes,
            "applied_count": len(applied),
            "already_present_count": len(already_present),
            "deferred_indexes_count": len(deferred_indexes),
            "applied": applied,
            "already_present": already_present,
            "deferred_indexes": deferred_indexes,
            "planned": [{"kind": s["kind"], "name": s["name"]} for s in to_apply] if dry_run else [],
            "missing_tables": missing,
            "verified": len(missing) == 0 if not dry_run else True,
        }
