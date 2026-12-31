"""Shared set-up for CDC tests: a migration on the in-memory source and target, and binlog event builders."""
from __future__ import annotations

import time
from decimal import Decimal

from sqlalchemy import select

from app.agents.cdc_agent import CDCAgent, CdcRowChange
from app.db import session_scope
from app.models import CdcDeadLetter
from app.services.events import latest_artifact

BINLOG = "mysql-bin.000010"


class Harness:
    def __init__(self, env):
        self.client, self.source, self.target = env["client"], env["source"], env["target"]
        self.mid = self.client.post("/api/migrations", json={"name": "cdc-recovery"}).json()["id"]
        for path, body in (
            ("discover-schema", {"sync": True}),
            ("generate-ddl", {"sync": True}),
            ("ddl/approve", {}),
            ("deploy-schema", {"sync": True}),
        ):
            assert self.client.post(f"/api/migrations/{self.mid}/{path}", json=body).status_code == 200

    def bulk(self, **body):
        r = self.client.post(f"/api/migrations/{self.mid}/bulk/start", json={"sync": True, **body})
        assert r.status_code == 200, r.text
        self.target.commits = 0
        return r.json()["result"]

    def run(self, events, **kw):
        with session_scope() as s:
            ddl = dict(latest_artifact(s, self.mid, "ddl").content)
        if events is not None:
            kw["event_stream"] = events
        return CDCAgent().run(self.target, self.source, migration_id=self.mid, ddl_artifact=ddl, **kw)

    def start_pos(self, **kw):
        return CDCAgent().resolve_start_position(self.source, migration_id=self.mid, **kw)

    def post(self, path, **body):
        return self.client.post(f"/api/migrations/{self.mid}/cdc/{path}", json=body)

    def get(self, path):
        return self.client.get(f"/api/migrations/{self.mid}/cdc/{path}").json()

    def dead_letters(self, status="pending"):
        """Keys of the stored dead letters with this status."""
        with session_scope() as s:
            stmt = select(CdcDeadLetter.source_pk).where(
                CdcDeadLetter.migration_id == self.mid, CdcDeadLetter.status == status
            )
            return [pk[0] for pk in s.scalars(stmt.order_by(CdcDeadLetter.id))]

    def customers(self):
        return {k[0]: v for k, v in self.target.tables["customers"].items()}


def cust(i, name="n", email="e"):
    return {"customer_id": i, "email": email, "full_name": name, "tier": "standard", "credit_limit": Decimal("1.00")}


def rows(op, values, pos, *, ts=None):
    """A binlog row event: never a safe place to stop by itself."""
    if op == "UPDATE":
        payload = [{"before_values": b, "after_values": a} for b, a in values]
    else:
        payload = [{"values": v} for v in values]
    return CdcRowChange(op, "customers", payload, BINLOG, pos, ts or time.time(), tx_end=False)


def commit(pos, *, ts=None):
    return CdcRowChange("COMMIT", log_file=BINLOG, log_pos=pos, timestamp=ts or time.time())
