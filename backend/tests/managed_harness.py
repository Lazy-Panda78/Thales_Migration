"""Set-up for managed CDC tests: in-memory databases, and change files written like Datastream writes them."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app.agents.cdc_consumer import ManagedCdcConsumer
from app.connectors.datastream_client import LocalStreamControl
from app.connectors.factory import ManagedCdcPipeline, set_factories
from app.connectors.object_store import LocalObjectStore
from app.db import session_scope
from app.models import CdcFile, CdcParkedKey
from app.services import cdc_ledger, cdc_managed
from app.services.events import latest_artifact
from tests.cdc_harness import Harness, cust
from tests.datastream_files import Change, Column, write_file

LOG = "mysql-bin.000010"
START = 102400  # FakeSource's binlog position


class ManagedHarness(Harness):
    def __init__(self, env, root):
        self.root = root
        root.mkdir()
        self.control = LocalStreamControl()
        self.pipeline = ManagedCdcPipeline(LocalObjectStore(root), self.control, local=True)
        set_factories(source=lambda _o: env["source"], target=lambda _o: env["target"], pipeline=lambda _o: self.pipeline)
        super().__init__(env)

    # ------------------------------------------------------------------ source
    def row(self, i):
        return next((r for r in self.source.tables_data["customers"] if r["customer_id"] == i), None)

    def change(self, kind, i, pos, name="n", *, log=LOG, at=None, apply=True):
        """A change of customer ``i``; ``apply`` also makes it on the source."""
        row = cust(i, name, f"e{i}")
        if apply:
            rows = self.source.tables_data["customers"]
            rows[:] = [r for r in rows if r["customer_id"] != i]
            if kind in ("INSERT", "UPDATE-INSERT"):
                rows.append(row)
        return Change("customers", kind, log, START + pos, row, at or datetime.now(timezone.utc))

    def columns(self, table="customers"):
        return [Column(c["name"], c["data_type"], c["source_type"]) for c in self.ddl()["table_mappings"][table]["columns"]]

    def file(self, *changes, columns=None, table="customers", name=None):
        self.source.binlog["position"] = max(
            [self.source.binlog["position"], *(c.log_pos for c in changes if c.log_file == LOG)]
        )
        return write_file(
            self.root, "thales", table, columns or self.columns(table), ["customer_id"], changes, name=name,
            at=datetime.now(timezone.utc) - timedelta(minutes=1),
        )

    # ------------------------------------------------------------------ replication
    def ddl(self):
        with session_scope() as s:
            return dict(latest_artifact(s, self.mid, "ddl").content)

    def ready(self):
        self.bulk()
        return self

    def consumer(self, **kw):
        return ManagedCdcConsumer(self.mid, self.source, self.target, self.pipeline, self.ddl(), **kw)

    def consume(self, **kw):
        cdc_managed.cdc_stream.ensure_stream(self.mid, self.source, self.pipeline, self.ddl()["table_mappings"])
        return self.consumer(**kw).run(until_idle=True)

    def job(self):
        """The same through the API and the job runner."""
        r = self.post("start", until_idle=True, sync=True)
        assert r.status_code == 202, r.text
        return r.json()["result"]

    # ------------------------------------------------------------------ state
    def files(self, status):
        with session_scope() as s:
            return s.query(CdcFile).filter_by(migration_id=self.mid, status=status).count()

    def parked(self):
        with session_scope() as s:
            return {tuple(k.source_pk): k.reason for k in s.query(CdcParkedKey).filter_by(migration_id=self.mid)}

    def issues(self):
        with session_scope() as s:
            return {(i.table_name, i.kind) for i in cdc_ledger.open_issues(s, self.mid)}

    def same(self):
        want = {r["customer_id"]: (r["full_name"], r["email"]) for r in self.source.tables_data["customers"]}
        got = {k: (v["full_name"], v["email"]) for k, v in self.customers().items()}
        assert got == want
