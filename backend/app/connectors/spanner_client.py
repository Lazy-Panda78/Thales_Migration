"""Cloud Spanner target adapter (GoogleSQL dialect). Works against the real instance or the emulator."""
from __future__ import annotations

import hashlib
import json
import os
import threading
from typing import Any, Sequence

import google.auth
from google.cloud import spanner
from google.cloud.spanner_v1 import param_types

from app.config import Settings
from app.connectors import sql_builders as sb
from app.connectors.base import VERSION_TABLE, AggSpec, Mutation, RowVersion, VersionedMutation

_PARAM_TYPES = {
    "INT64": param_types.INT64, "STRING": param_types.STRING, "NUMERIC": param_types.NUMERIC,
    "FLOAT64": param_types.FLOAT64, "BOOL": param_types.BOOL, "BYTES": param_types.BYTES,
    "DATE": param_types.DATE, "TIMESTAMP": param_types.TIMESTAMP, "JSON": param_types.JSON,
}

_VERSION_DDL = f"""CREATE TABLE {VERSION_TABLE} (
  scope STRING(64) NOT NULL,
  key_hash STRING(64) NOT NULL,
  table_name STRING(200) NOT NULL,
  log_seq INT64 NOT NULL,
  log_pos INT64 NOT NULL,
  digest STRING(64) NOT NULL,
  deleted BOOL NOT NULL,
  updated_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp=true)
) PRIMARY KEY (scope, key_hash)"""

_client_lock = threading.Lock()
_clients: dict[tuple, spanner.Client] = {}


def _base_type(spanner_type: str) -> str:
    return spanner_type.split("(")[0].strip().upper()


def _group_mutations(mutations: Sequence[Mutation]) -> list[tuple[str, str, tuple[str, ...], list[list[Any]]]]:
    """Merge consecutive mutations of the same kind, table and columns without changing their order."""
    groups: list[tuple[str, str, tuple[str, ...], list[list[Any]]]] = []
    for m in mutations:
        if groups and groups[-1][:3] == (m.kind, m.table, m.columns):
            groups[-1][3].append(list(m.values))
        else:
            groups.append((m.kind, m.table, m.columns, [list(m.values)]))
    return groups


class SpannerTarget:
    def __init__(
        self,
        project: str,
        instance_id: str,
        database_id: str,
        credentials_path: str | None = None,
        emulator_host: str | None = None,
        credentials_info: dict[str, Any] | None = None,
    ):
        self.emulator_host = emulator_host
        if emulator_host:
            os.environ["SPANNER_EMULATOR_HOST"] = emulator_host
        else:
            os.environ.pop("SPANNER_EMULATOR_HOST", None)

        self.project, self.instance_id, self.database_id = project, instance_id, database_id
        info_hash = (
            hashlib.sha256(json.dumps(credentials_info, sort_keys=True).encode("utf-8")).hexdigest()[:16]
            if credentials_info
            else None
        )
        key = (project, credentials_path, info_hash, emulator_host)
        with _client_lock:
            client = _clients.get(key)
            if client is None:
                if emulator_host:
                    client = spanner.Client(project=project or "local-project", disable_builtin_metrics=True)
                elif credentials_info:
                    creds, detected_proj = google.auth.load_credentials_from_dict(credentials_info)
                    client = spanner.Client(
                        project=project or credentials_info.get("project_id") or credentials_info.get("quota_project_id") or detected_proj,
                        credentials=creds,
                        disable_builtin_metrics=True,
                    )
                elif credentials_path:
                    creds, detected_proj = google.auth.load_credentials_from_file(credentials_path)
                    client = spanner.Client(
                        project=project or detected_proj or None,
                        credentials=creds,
                        disable_builtin_metrics=True,
                    )
                else:
                    client = spanner.Client(project=project or None, disable_builtin_metrics=True)
                _clients[key] = client
        self.client = client
        self.instance = client.instance(instance_id)
        self.database = self.instance.database(database_id)

    @classmethod
    def from_settings(cls, s: Settings, database: str | None = None) -> "SpannerTarget":
        creds = s.google_application_credentials
        if creds and not os.path.exists(creds):
            creds = None  # fall back to ADC
        return cls(s.spanner_project, s.spanner_instance, database or s.spanner_database, creds, s.spanner_emulator_host)

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> "SpannerTarget":
        creds_path = cfg.get("credentials_path")
        if creds_path and not os.path.exists(creds_path):
            creds_path = None
        return cls(
            project=cfg.get("project") or "",
            instance_id=cfg["instance"],
            database_id=cfg["database"],
            credentials_path=creds_path,
            emulator_host=cfg.get("emulator_host") or None,
            credentials_info=cfg.get("credentials_info"),
        )

    def close(self) -> None:  # client is shared/pooled
        return None

    # ------------------------------------------------------------------ generic
    def execute(self, sql: str, params: dict[str, Any] | None = None, types: dict[str, Any] | None = None) -> list[list[Any]]:
        with self.database.snapshot() as snap:
            return [list(r) for r in snap.execute_sql(sql, params=params or None, param_types=types or None)]

    def scalar(self, sql: str) -> Any:
        rows = self.execute(sql)
        return rows[0][0] if rows else None

    def ping(self) -> dict[str, Any]:
        if not self.instance.exists():
            return {"ok": False, "error": f"instance '{self.instance_id}' not found in project '{self.project}'"}
        if not self.database.exists():
            return {"ok": False, "error": f"database '{self.database_id}' not found in instance '{self.instance_id}'"}
        self.execute("SELECT 1")
        tbls = sorted(self.list_tables())
        return {
            "ok": True,
            "project": self.project,
            "instance": self.instance_id,
            "database": self.database_id,
            "tables": len(tbls),
            "table_names": tbls[:25],
            "emulator": bool(self.emulator_host),
        }

    # ------------------------------------------------------------------ schema introspection
    def list_tables(self) -> set[str]:
        rows = self.execute("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '' AND TABLE_TYPE = 'BASE TABLE'")
        return {r[0] for r in rows}

    def list_columns(self) -> dict[str, dict[str, dict[str, Any]]]:
        rows = self.execute(
            "SELECT TABLE_NAME, COLUMN_NAME, SPANNER_TYPE, IS_NULLABLE, ORDINAL_POSITION "
            "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '' ORDER BY TABLE_NAME, ORDINAL_POSITION"
        )
        out: dict[str, dict[str, dict[str, Any]]] = {}
        for t, c, typ, nullable, pos in rows:
            out.setdefault(t, {})[c] = {"type": typ, "nullable": nullable == "YES", "ordinal": pos}
        return out

    def list_indexes(self) -> dict[str, str]:
        rows = self.execute(
            "SELECT INDEX_NAME, TABLE_NAME FROM INFORMATION_SCHEMA.INDEXES "
            "WHERE TABLE_SCHEMA = '' AND INDEX_TYPE = 'INDEX' AND SPANNER_IS_MANAGED = FALSE"
        )
        return {r[0]: r[1] for r in rows}

    def list_constraints(self) -> set[str]:
        rows = self.execute(
            "SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS "
            "WHERE CONSTRAINT_SCHEMA = '' AND CONSTRAINT_TYPE IN ('FOREIGN KEY', 'CHECK')"
        )
        return {r[0] for r in rows}

    def primary_keys(self) -> dict[str, list[str]]:
        rows = self.execute(
            "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.INDEX_COLUMNS "
            "WHERE TABLE_SCHEMA = '' AND INDEX_NAME = 'PRIMARY_KEY' ORDER BY TABLE_NAME, ORDINAL_POSITION"
        )
        out: dict[str, list[str]] = {}
        for t, c in rows:
            out.setdefault(t, []).append(c)
        return out

    def get_ddl(self) -> list[str]:
        self.database.reload()
        return list(self.database.ddl_statements)

    def apply_ddl(self, statements: list[str], timeout: int = 1200) -> None:
        if not statements:
            return
        op = self.database.update_ddl(statements)
        op.result(timeout)

    # ------------------------------------------------------------------ data
    def count(self, table: str) -> int:
        return int(self.scalar(f"SELECT COUNT(*) FROM {sb.quote(table)}") or 0)

    def write_rows(self, table: str, columns: list[str], rows: list[Sequence[Any]]) -> None:
        """Idempotent upsert: re-applying a batch after a crash produces the same result."""
        with self.database.batch() as batch:
            batch.insert_or_update(table=table, columns=columns, values=[list(r) for r in rows])

    def delete_keys(self, table: str, keys: list[Sequence[Any]]) -> None:
        """Idempotent delete by primary key tuples."""
        if not keys:
            return
        with self.database.batch() as batch:
            batch.delete(table=table, keyset=spanner.KeySet(keys=[list(k) for k in keys]))

    def replace_row(self, table: str, columns: list[str], old_key: Sequence[Any], new_row: Sequence[Any]) -> None:
        """Atomically delete an old primary key and upsert the updated row (CDC PK-change update)."""
        with self.database.batch() as batch:
            batch.delete(table=table, keyset=spanner.KeySet(keys=[list(old_key)]))
            batch.insert_or_update(table=table, columns=columns, values=[list(new_row)])

    def apply_mutations(self, mutations: Sequence[Mutation]) -> None:
        """Commit ordered upserts and deletes atomically. Neighbouring upserts to one table share a mutation."""
        if not mutations:
            return
        with self.database.batch() as batch:
            for kind, table, columns, rows in _group_mutations(mutations):
                if kind == "delete":
                    batch.delete(table=table, keyset=spanner.KeySet(keys=rows))
                else:
                    batch.insert_or_update(table=table, columns=columns, values=rows)

    def ensure_version_table(self) -> None:
        if VERSION_TABLE not in self.list_tables():
            self.apply_ddl([_VERSION_DDL])

    def apply_versioned(self, scope: str, changes: Sequence[VersionedMutation]) -> list[str]:
        """Compare each change with the stored version of its key and write the newer ones, in one transaction."""
        from app.agents.cdc_versioned_apply import decide

        def work(txn: Any) -> list[str]:
            keys = [[scope, c.key_hash] for c in changes]
            stored = {
                r[0]: RowVersion(int(r[1]), int(r[2]), r[3])
                for r in txn.read(
                    VERSION_TABLE, ("key_hash", "log_seq", "log_pos", "digest"), spanner.KeySet(keys=keys)
                )
            }
            decisions = [decide(stored.get(c.key_hash), c.version) for c in changes]
            newer = [c for c, d in zip(changes, decisions) if d == "apply"]
            for kind, table, columns, rows in _group_mutations([c.mutation for c in newer]):
                if kind == "delete":
                    txn.delete(table, spanner.KeySet(keys=rows))
                else:
                    txn.insert_or_update(table, columns, rows)
            if newer:
                txn.insert_or_update(
                    VERSION_TABLE,
                    ("scope", "key_hash", "table_name", "log_seq", "log_pos", "digest", "deleted", "updated_at"),
                    [
                        [
                            scope, c.key_hash, c.mutation.table, c.version.seq, c.version.pos, c.version.digest,
                            c.mutation.kind == "delete", spanner.COMMIT_TIMESTAMP,
                        ]
                        for c in newer
                    ],
                )
            return decisions

        return self.database.run_in_transaction(work) if changes else []

    def fetch_range(
        self, table: str, columns: list[str], pk: list[str], pk_types: list[str],
        after: Sequence[Any] | None = None, until: Sequence[Any] | None = None,
        lower: Any = None, upper: Any = None, limit: int | None = None,
    ) -> list[tuple]:
        bases = [_base_type(t) for t in pk_types]
        sql, params = sb.build_range_select(
            table, columns, pk, named=True, after=after, until=until, lower=lower, upper=upper, limit=limit, pk_types=bases,
        )
        types = {k: _PARAM_TYPES[v] for k, v in params.type_dict().items() if v in _PARAM_TYPES}
        return [tuple(r) for r in self.execute(sql, params.as_dict(), types)]

    def read_keys(self, table: str, columns: list[str], keys: list[Sequence[Any]]) -> list[tuple]:
        if not keys:
            return []
        with self.database.snapshot() as snap:
            ks = spanner.KeySet(keys=[list(k) for k in keys])
            return [tuple(r) for r in snap.read(table=table, columns=columns, keyset=ks)]

    def aggregates(self, table: str, specs: list[AggSpec], column_types: dict[str, str]) -> dict[str, Any]:
        bases = {k: _base_type(v) for k, v in column_types.items()}
        sql, keys = sb.build_aggregate_select(table, specs, dialect="spanner", column_types=bases)
        row = self.execute(sql)[0]
        return dict(zip(keys, row))

    def group_counts(self, table: str, column: str) -> dict[Any, int]:
        return {r[0]: int(r[1]) for r in self.execute(sb.build_group_counts(table, column))}

    def orphan_count(self, table: str, columns: list[str], ref_table: str, ref_columns: list[str]) -> int:
        use_hint = not bool(self.emulator_host)
        distinct_orphans = int(
            self.scalar(
                sb.build_orphan_key_count(table, columns, ref_table, ref_columns, hash_join_hint=use_hint)
            )
            or 0
        )
        if distinct_orphans == 0:
            return 0
        return int(
            self.scalar(
                sb.build_orphan_count(table, columns, ref_table, ref_columns, hash_join_hint=use_hint)
            )
            or 0
        )


def ensure_emulator_database(project: str, instance_id: str, database_id: str) -> dict[str, Any]:
    """Create instance + database on the Spanner emulator (local dev/tests only)."""
    if not os.environ.get("SPANNER_EMULATOR_HOST"):
        raise RuntimeError("SPANNER_EMULATOR_HOST is not set; refusing to create resources on a real instance")
    client = spanner.Client(project=project)
    instance = client.instance(
        instance_id, configuration_name=f"projects/{project}/instanceConfigs/emulator-config",
        display_name=instance_id, node_count=1,
    )
    created = []
    if not instance.exists():
        instance.create().result(120)
        created.append("instance")
    database = instance.database(database_id)
    if not database.exists():
        database.create().result(120)
        created.append("database")
    return {"created": created, "instance": instance_id, "database": database_id}
