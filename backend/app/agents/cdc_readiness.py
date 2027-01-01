"""Read-only checks before managed CDC starts: source settings, table structure and configuration."""
from __future__ import annotations

from typing import Any

from app.agents.cdc_agent import check_mysql_cdc_readiness
from app.config import get_settings
from app.connectors.base import VERSION_TABLE, SourceAdapter
from app.connectors.factory import managed_cdc_configured

_FK_SQL = (
    "SELECT TABLE_NAME, CONSTRAINT_NAME, DELETE_RULE, UPDATE_RULE FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS "
    "WHERE CONSTRAINT_SCHEMA = %s"
)
_REWRITES = ("CASCADE", "SET NULL", "SET DEFAULT")


def check_managed_cdc_readiness(source: SourceAdapter, ddl_artifact: dict[str, Any] | None) -> dict[str, Any]:
    out = check_mysql_cdc_readiness(source)
    cfg = get_settings()
    mappings: dict[str, dict[str, Any]] = (ddl_artifact or {}).get("table_mappings") or {}

    # MySQL carries out these actions inside InnoDB and does not write the child rows to the binlog.
    hidden, cascades = [], []
    for fk in source.query(_FK_SQL, (source.database,)):
        if mappings and fk["TABLE_NAME"] not in mappings:
            continue
        name = f"{fk['TABLE_NAME']}.{fk['CONSTRAINT_NAME']}"
        if fk["UPDATE_RULE"] in _REWRITES or fk["DELETE_RULE"] in ("SET NULL", "SET DEFAULT"):
            hidden.append(name)
        elif fk["DELETE_RULE"] == "CASCADE":
            cascades.append(name)
    keyless = sorted(t for t, m in mappings.items() if m.get("synthetic_pk"))
    probe = cfg.cdc_probe_table

    extra = [
        ("datastream", "Datastream and bucket configured", managed_cdc_configured(), True, cfg.cdc_bucket or None),
        ("foreign_key_actions", "No foreign key changes child rows without logging them (ON DELETE SET NULL, ON UPDATE CASCADE)",
         not hidden, True, hidden),
        ("primary_keys", "Every replicated table has a primary key", not keyless, True, keyless),
        ("reserved_table", f"No source table is named {VERSION_TABLE}", VERSION_TABLE not in mappings, True, None),
        ("cascade_deletes", "Foreign keys with ON DELETE CASCADE also exist on the target, so child rows are removed there",
         not cascades, False, cascades),
        ("probe_table", "Probe table exists (measures real end-to-end delay)", bool(probe) and _exists(source, str(probe)),
         bool(probe), probe),
    ]
    for key, title, passed, required, value in extra:
        out["checks"].append({"key": key, "title": title, "passed": passed, "required": required, "value": value})
    out["mode"] = "datastream"
    out["errors"] = [c["title"] for c in out["checks"] if c["required"] and not c["passed"]]
    out["warnings"] = [c["title"] for c in out["checks"] if not c["required"] and not c["passed"]]
    out["ready"] = not out["errors"]
    return out


def _exists(source: SourceAdapter, table: str) -> bool:
    return bool(
        source.query(
            "SELECT 1 AS ok FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
            (source.database, table),
        )
    )
