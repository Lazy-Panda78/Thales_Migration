"""Universal SQL source adapter, multi-dialect DDL, URI parser, and live SQLite -> Spanner E2E tests."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from app.agents.ddl_transformer import DDLTransformerAgent
from app.agents.schema_discovery import SchemaDiscoveryAgent
from app.connectors import sql_builders as sb
from app.connectors.base import AggSpec
from app.connectors.factory import set_factories
from app.connectors.sqlite_client import SQLiteSource
from app.services.connection_store import parse_connection_uri
from tests.fakes import FakeTarget


def test_parse_connection_uri_all_sql_schemes():
    pg = parse_connection_uri("postgresql://alice:s3cr3t@db.neon.tech:5432/appdb?sslmode=require&schema=analytics")
    assert pg["engine"] == "postgresql"
    assert pg["host"] == "db.neon.tech"
    assert pg["port"] == 5432
    assert pg["user"] == "alice"
    assert pg["password"] == "s3cr3t"
    assert pg["database"] == "appdb"
    assert pg["schema_name"] == "analytics"
    assert pg["ssl_enabled"] is True

    my = parse_connection_uri("mysql://root:pass@127.0.0.1/b2b_software_migration")
    assert my["engine"] == "mysql" and my["port"] == 3306 and my["database"] == "b2b_software_migration"

    sq = parse_connection_uri("sqlite:///tmp/demo.sqlite3")
    assert sq["engine"] == "sqlite" and sq["database"].endswith("demo.sqlite3")

    ms = parse_connection_uri("mssql://sa:Pass123@sql.contoso.com/SalesDB")
    assert ms["engine"] == "mssql" and ms["port"] == 1433 and ms["schema_name"] == "dbo"

    ora = parse_connection_uri("oracle://hr:welcome@ora.internal:1521/FREEPDB1")
    assert ora["engine"] == "oracle" and ora["port"] == 1521 and ora["database"] == "FREEPDB1"

    with pytest.raises(ValueError):
        parse_connection_uri("redis://localhost:6379/0")


def test_sql_builders_multi_dialect():
    assert sb.quote("orders", "mysql") == "`orders`"
    assert sb.quote("orders", "postgresql") == '"orders"'
    assert sb.quote("orders", "sqlite") == '"orders"'
    assert sb.quote("orders", "mssql") == "[orders]"
    assert sb.quote("orders", "oracle") == '"orders"'

    sql_ms, _ = sb.build_range_select("orders", ["id", "amt"], ["id"], named=False, limit=50, dialect="mssql")
    assert "SELECT TOP 50 [id], [amt] FROM [orders]" in sql_ms

    sql_ora, params_ora = sb.build_range_select(
        "orders", ["id"], ["id"], named=False, lower=10, limit=25, dialect="oracle", placeholder=":p"
    )
    assert "FETCH FIRST 25 ROWS ONLY" in sql_ora
    assert ":p0" in sql_ora and params_ora.as_dict() == {"p0": 10}

    agg_pg, _ = sb.build_aggregate_select("orders", [AggSpec("note", "sum_bytes")], dialect="postgresql")
    assert "OCTET_LENGTH" in agg_pg


def test_offline_ddl_postgres_tsql_oracle():
    agent = SchemaDiscoveryAgent()

    pg_ddl = """
    CREATE TABLE accounts (
        account_id BIGSERIAL PRIMARY KEY,
        external_id UUID NOT NULL UNIQUE,
        email VARCHAR(255) NOT NULL,
        metadata JSONB,
        avatar BYTEA,
        client_ip INET,
        active BOOLEAN NOT NULL DEFAULT true,
        created_at TIMESTAMPTZ NOT NULL
    );
    CREATE INDEX idx_accounts_email ON accounts (email);
    """
    pg_inv = agent.discover_from_ddl(pg_ddl, database="pg_app", dialect="postgres")
    assert len(pg_inv.tables) == 1
    t = pg_inv.tables[0]
    assert t.primary_key == ["account_id"]
    assert any(i.name == "idx_accounts_email" for i in t.indexes)
    ddl = DDLTransformerAgent().transform(pg_inv)
    full_sql = ddl["full_sql"]
    assert "STRING(36)" in full_sql  # UUID
    assert "JSON" in full_sql  # JSONB
    assert "BYTES(MAX)" in full_sql  # BYTEA
    assert "BOOL" in full_sql  # BOOLEAN
    assert "TIMESTAMP" in full_sql  # TIMESTAMPTZ

    tsql_ddl = """
    CREATE TABLE invoices (
        invoice_id INT PRIMARY KEY,
        tracking_guid UNIQUEIDENTIFIER NOT NULL,
        customer_name NVARCHAR(120) NOT NULL,
        amount MONEY NOT NULL,
        issued_at DATETIME2 NOT NULL
    );
    """
    tsql_inv = agent.discover_from_ddl(tsql_ddl, database="mssql_app", dialect="tsql")
    tsql_out = DDLTransformerAgent().transform(tsql_inv)["full_sql"]
    assert "STRING(36)" in tsql_out
    assert "STRING(120)" in tsql_out
    assert "NUMERIC" in tsql_out

    oracle_ddl = """
    CREATE TABLE shipments (
        shipment_id NUMBER(18, 0) PRIMARY KEY,
        carrier_code VARCHAR2(32) NOT NULL,
        freight_cost NUMBER(12, 2) NOT NULL,
        manifest CLOB
    );
    """
    ora_inv = agent.discover_from_ddl(oracle_ddl, database="ora_app", dialect="oracle")
    ora_out = DDLTransformerAgent().transform(ora_inv)["full_sql"]
    assert "STRING(32)" in ora_out
    assert "NUMERIC" in ora_out
    assert "STRING(MAX)" in ora_out


def test_live_sqlite_end_to_end_migration(env, tmp_path: Path):
    db_file = tmp_path / "shop.sqlite3"
    con = sqlite3.connect(str(db_file))
    try:
        con.executescript(
            """
            PRAGMA foreign_keys = ON;
            CREATE TABLE categories (
                category_id INTEGER PRIMARY KEY,
                code VARCHAR(32) NOT NULL UNIQUE,
                title VARCHAR(100) NOT NULL
            );
            CREATE TABLE items (
                item_id INTEGER PRIMARY KEY,
                category_id INTEGER NOT NULL REFERENCES categories(category_id),
                name VARCHAR(120) NOT NULL,
                price NUMERIC(10, 2) NOT NULL,
                active BOOLEAN NOT NULL DEFAULT 1
            );
            CREATE INDEX idx_items_category ON items(category_id);

            INSERT INTO categories VALUES (1, 'SEC', 'Cloud Security'), (2, 'IAM', 'Identity');
            INSERT INTO items VALUES
              (101, 1, 'CipherTrust Manager', 1499.50, 1),
              (102, 1, 'Luna HSM', 4999.00, 1),
              (103, 2, 'SafeNet Access', 299.99, 0);
            """
        )
        con.commit()
    finally:
        con.close()

    c = env["client"]
    tgt = FakeTarget()
    set_factories(source=lambda _opts: SQLiteSource(str(db_file)), target=lambda _opts: tgt)

    ping = c.post("/api/connections/source/test", json={"engine": "sqlite", "database": str(db_file)}).json()
    assert ping["ok"] is True and ping["engine"] == "sqlite" and ping["tables"] == 2

    mig = c.post("/api/migrations", json={"name": "sqlite-e2e", "source_database": str(db_file)}).json()
    mid = mig["id"]

    disc = c.post(f"/api/migrations/{mid}/discover-schema", json={"sync": True}).json()
    assert disc["result"]["tables"] == 2
    assert c.post(f"/api/migrations/{mid}/compatibility/approve", json={}).status_code == 200

    ddl_res = c.post(f"/api/migrations/{mid}/generate-ddl", json={"sync": True}).json()
    assert ddl_res["result"]["summary"]["tables"] == 2
    assert c.post(f"/api/migrations/{mid}/ddl/approve").status_code == 200
    assert c.post(f"/api/migrations/{mid}/deploy-schema", json={"sync": True}).json()["result"]["verified"] is True

    bulk = c.post(
        f"/api/migrations/{mid}/bulk/start",
        json={"batch_size": 10, "workers": 1, "partitions_per_table": 1, "sync": True},
    ).json()
    assert bulk["result"]["rows_copied_this_run"] == 5 and bulk["result"]["paused"] is False
    bstat = c.get(f"/api/migrations/{mid}/bulk/status").json()
    assert bstat["total_rejected"] == 0 and bstat["percent_complete"] == 100.0

    val = c.post(f"/api/migrations/{mid}/validation/run", json={"sync": True}).json()
    assert val["result"]["passed"] is True
    assert val["result"]["total_discrepancies"] == 0


def test_api_parse_uri_and_engine_save(env):
    client = env["client"]
    r = client.post(
        "/api/connections/source/parse-uri",
        json={"uri": "postgresql://dev:pw@pg.example.com:5432/orders_db?sslmode=require"},
    )
    assert r.status_code == 200
    cfg = r.json()["config"]
    assert cfg["engine"] == "postgresql" and cfg["ssl_enabled"] is True

    save = client.put(
        "/api/connections/source",
        json={"engine": "postgresql", "host": "pg.example.com", "port": 5432, "user": "dev", "password": "pw", "database": "orders_db", "ssl_enabled": True},
    )
    assert save.status_code == 200
    src_info = save.json()["source"]
    assert src_info["engine"] == "postgresql"
    assert src_info["dsn"] == "postgresql://dev@pg.example.com:5432/orders_db"
    assert "pw" not in str(src_info)


def test_universal_polling_cdc_insert_update_delete(tmp_path: Path):
    import threading
    import time
    from app.agents.cdc_agent import CDCAgent, _parse_log_pos, check_mysql_cdc_readiness

    assert _parse_log_pos("0/24D45D0") == 0x24D45D0
    assert _parse_log_pos("12345") == 12345

    # Verify build_table_specs enforces topological load_levels (real DDL artifact key)
    # even when Postgres JSONB reorders table_mappings keys by key length ("orders" before "customers")
    from app.agents.cdc_agent import build_table_specs as _bts
    ordered_specs = _bts({
        "load_levels": [["customers", "features"], ["products"], ["orders"]],
        "table_mappings": {
            "orders": {"primary_key": ["order_id"], "columns": [{"name": "order_id", "conversion": "int", "nullable": False}]},
            "features": {"primary_key": ["feature_id"], "columns": [{"name": "feature_id", "conversion": "int", "nullable": False}]},
            "products": {"primary_key": ["product_id"], "columns": [{"name": "product_id", "conversion": "int", "nullable": False}]},
            "customers": {"primary_key": ["customer_id"], "columns": [{"name": "customer_id", "conversion": "int", "nullable": False}]},
        },
    })
    assert list(ordered_specs.keys()) == ["customers", "features", "products", "orders"]

    # Also verify parent->child FK ordering in _PollingSnapshotCdcStream for:
    # 1) baseline catchup (missing target rows inserted parent-first, stale target-only rows deleted child-first)
    # 2) live parent+child INSERT -> UPDATE -> child+parent DELETE
    fk_db = tmp_path / "cdc_fk.sqlite3"
    c_fk = sqlite3.connect(str(fk_db))
    c_fk.executescript(
        """
        PRAGMA foreign_keys = ON;
        CREATE TABLE parents (parent_id INTEGER PRIMARY KEY, name VARCHAR(64) NOT NULL);
        CREATE TABLE children (child_id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(parent_id), label VARCHAR(64) NOT NULL);
        INSERT INTO parents VALUES (1, 'p1'), (2, 'p2_missing_on_tgt');
        INSERT INTO children VALUES (10, 1, 'c1'), (20, 2, 'c2_missing_on_tgt');
        """
    )
    c_fk.commit()
    c_fk.close()
    fk_src = SQLiteSource(str(fk_db))
    fk_tgt = FakeTarget()
    try:
        fk_inv = SchemaDiscoveryAgent().discover(fk_src, exact_counts=True)
        fk_ddl = DDLTransformerAgent().transform(fk_inv)
        # Scramble table_mappings order just like Postgres JSONB does (children before parents)
        fk_ddl["table_mappings"] = {
            "children": fk_ddl["table_mappings"]["children"],
            "parents": fk_ddl["table_mappings"]["parents"],
        }
        from app.agents.schema_deployer import SchemaDeployerAgent
        SchemaDeployerAgent().deploy(fk_tgt, fk_ddl)
        # Target has (1, 10) with stale label on child 10 (simulating mid-bulk/paused UPDATE),
        # plus a stale orphan-to-be pair (99, 990) deleted on source during pause,
        # and is missing (2, 20) inserted on source during bulk/pause.
        fk_tgt.write_rows("parents", ["parent_id", "name"], [[1, "p1"], [99, "stale_p"]])
        fk_tgt.write_rows("children", ["child_id", "parent_id", "label"], [[10, 1, "c1_stale_before_cdc"], [990, 99, "stale_c"]])

        seen_events: list[tuple[str, str, Any]] = []
        stop_fk = {"stop": False}

        def mutate_fk():
            time.sleep(0.5)
            cx = sqlite3.connect(str(fk_db))
            cx.execute("PRAGMA foreign_keys = ON")
            cx.execute("INSERT INTO parents VALUES (3, 'p3_live')")
            cx.execute("INSERT INTO children VALUES (30, 3, 'c3_live')")
            cx.commit()
            time.sleep(0.45)
            cx.execute("DELETE FROM children WHERE child_id = 30")
            cx.execute("DELETE FROM parents WHERE parent_id = 3")
            cx.commit()
            cx.close()
            time.sleep(0.5)
            stop_fk["stop"] = True

        t_fk = threading.Thread(target=mutate_fk, daemon=True)
        t_fk.start()
        from app.agents.cdc_agent import _PollingSnapshotCdcStream, build_table_specs
        fk_specs = build_table_specs(fk_ddl)
        assert list(fk_specs.keys()) == ["parents", "children"]
        fk_stream = _PollingSnapshotCdcStream(
            source=fk_src, specs=fk_specs, target=fk_tgt, ddl_artifact=fk_ddl,
            poll_interval=0.2, should_stop=lambda: stop_fk["stop"],
        )
        fk_summary = CDCAgent().run(
            fk_tgt, fk_src, ddl_artifact=fk_ddl, event_stream=fk_stream,
            should_stop=lambda: stop_fk["stop"],
            on_event=lambda op, tbl, pk: seen_events.append((op, tbl, pk)),
        )
        t_fk.join(timeout=4)
        assert fk_summary["dlq_count"] == 0
        assert fk_summary["stopped_by_request"] is True
        assert fk_summary["status"] == "paused"
        # Mid-bulk UPDATE on child 10 reconciled on cycle 1; unchanged parent 1 produced no spurious UPDATE
        assert ("UPDATE", "children", (10,)) in seen_events
        assert ("UPDATE", "parents", (1,)) not in seen_events
        assert fk_tgt.tables["children"][(10,)]["label"] == "c1"
        # Parent inserts MUST precede child inserts; child deletes MUST precede parent deletes
        assert seen_events.index(("INSERT", "parents", (2,))) < seen_events.index(("INSERT", "children", (20,)))
        assert seen_events.index(("DELETE", "children", (990,))) < seen_events.index(("DELETE", "parents", (99,)))
        assert seen_events.index(("INSERT", "parents", (3,))) < seen_events.index(("INSERT", "children", (30,)))
        assert seen_events.index(("DELETE", "children", (30,))) < seen_events.index(("DELETE", "parents", (3,)))
        assert set(fk_tgt.tables["parents"].keys()) == {(1,), (2,)}
        assert set(fk_tgt.tables["children"].keys()) == {(10,), (20,)}
    finally:
        fk_src.close()

    db_file = tmp_path / "cdc_demo.sqlite3"
    con = sqlite3.connect(str(db_file))
    con.executescript(
        """
        CREATE TABLE notes (note_id INTEGER PRIMARY KEY, title VARCHAR(100) NOT NULL);
        INSERT INTO notes VALUES (1, 'initial');
        """
    )
    con.commit()
    con.close()

    src = SQLiteSource(str(db_file))
    tgt = FakeTarget()
    try:
        readiness = check_mysql_cdc_readiness(src)
        assert readiness["ready"] is True

        inv = SchemaDiscoveryAgent().discover(src, exact_counts=True)
        ddl = DDLTransformerAgent().transform(inv)
        from app.agents.schema_deployer import SchemaDeployerAgent
        SchemaDeployerAgent().deploy(tgt, ddl)
        tgt.write_rows("notes", ["note_id", "title"], [[1, "initial"]])

        stop_flag = {"stop": False}

        def mutate():
            time.sleep(0.4)
            c2 = sqlite3.connect(str(db_file))
            c2.execute("INSERT INTO notes VALUES (2, 'added_live')")
            c2.execute("UPDATE notes SET title = 'updated_live' WHERE note_id = 1")
            c2.commit()
            time.sleep(0.5)
            c2.execute("DELETE FROM notes WHERE note_id = 2")
            c2.commit()
            c2.close()
            time.sleep(0.6)
            stop_flag["stop"] = True

        t = threading.Thread(target=mutate, daemon=True)
        t.start()
        from app.agents.cdc_agent import _PollingSnapshotCdcStream, build_table_specs
        specs = build_table_specs(ddl)
        stream = _PollingSnapshotCdcStream(
            source=src, specs=specs, poll_interval=0.2, should_stop=lambda: stop_flag["stop"]
        )
        summary = CDCAgent().run(
            tgt,
            src,
            ddl_artifact=ddl,
            event_stream=stream,
            should_stop=lambda: stop_flag["stop"],
        )
        t.join(timeout=3)
        assert summary["counts"]["INSERT"] == 1
        assert summary["counts"]["UPDATE"] == 1
        assert summary["counts"]["DELETE"] == 1
        assert tgt.tables["notes"][(1,)]["title"] == "updated_live"
        assert (2,) not in tgt.tables["notes"]
    finally:
        src.close()


def test_inline_orphan_recovery_and_conflict_guards(env):
    from app.config import get_settings
    from app.db import session_scope
    from app.models import BulkCheckpoint, BulkTableProgress, Job, Migration
    from app.orchestration.jobs import enqueue_job, reclaim_stale_inline_jobs

    c = env["client"]
    mig = c.post("/api/migrations", json={"name": "orphan-recovery"}).json()
    mid = mig["id"]
    c.post(f"/api/migrations/{mid}/discover-schema", json={"sync": True})
    c.post(f"/api/migrations/{mid}/compatibility/approve", json={})
    c.post(f"/api/migrations/{mid}/generate-ddl", json={"sync": True})
    c.post(f"/api/migrations/{mid}/ddl/approve")
    c.post(f"/api/migrations/{mid}/deploy-schema", json={"sync": True})

    # Simulate an inline bulk job orphaned by container restart
    orig_mode = get_settings().execution_mode
    get_settings().execution_mode = "inline"
    try:
        with session_scope() as s:
            j = enqueue_job(s, mid, "bulk_migration", params={}, requested_by="test")
            j.status = "running"
            j.worker_id = None
            m = s.get(Migration, mid)
            m.state = "BULK_MIGRATION_RUNNING"
            s.add(BulkTableProgress(migration_id=mid, table_name="orders", load_order=1, status="running", total_rows=10, rows_copied=10))
            s.add(BulkCheckpoint(migration_id=mid, table_name="orders", partition_id=0, status="running", rows_copied=10))
            jid = j.id

        # While running (fresh heartbeat), concurrent validation must return 409 without failing the migration
        conflict = c.post(f"/api/migrations/{mid}/validation/run", json={"sync": False})
        assert conflict.status_code == 409
        assert c.get(f"/api/migrations/{mid}").json()["state"] == "BULK_MIGRATION_RUNNING"

        # Startup recovery must cleanly pause stuck bulk progress + transition migration to PAUSED
        with session_scope() as s:
            reclaim_stale_inline_jobs(s, on_startup=True)
            j_after = s.get(Job, jid)
            assert j_after.status == "failed"
            m_after = s.get(Migration, mid)
            assert m_after.state == "PAUSED"
            tp = s.query(BulkTableProgress).filter_by(migration_id=mid, table_name="orders").one()
            assert tp.status == "paused"
    finally:
        get_settings().execution_mode = orig_mode
