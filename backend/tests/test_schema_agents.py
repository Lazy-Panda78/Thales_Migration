"""Unit tests for Schema Discovery (SQLGlot + Metadata), Compatibility Agent, DDL Transformer, and Deployer."""
from __future__ import annotations

from app.agents.compatibility import CompatibilityAgent
from app.agents.ddl_transformer import DDLTransformerAgent
from app.agents.schema_deployer import SchemaDeployerAgent
from app.agents.schema_discovery import SchemaDiscoveryAgent
from tests.fakes import FakeSource, FakeTarget


COMPLEX_MYSQL_DDL = """
CREATE TABLE `order` (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    total DECIMAL(40, 12) NOT NULL,
    status ENUM('new', 'done') NOT NULL DEFAULT 'new',
    notes MEDIUMTEXT,
    updated_at DATETIME ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id)
) ENGINE=MyISAM;

CREATE TABLE keyless_log (
    msg VARCHAR(100)
) ENGINE=InnoDB;

CREATE TABLE child_items (
    item_id BIGINT NOT NULL AUTO_INCREMENT,
    order_id BIGINT UNSIGNED NOT NULL,
    geo POINT,
    PRIMARY KEY (item_id),
    CONSTRAINT fk_ci_order FOREIGN KEY (order_id) REFERENCES `order` (id) ON DELETE SET NULL ON UPDATE CASCADE
) ENGINE=InnoDB;
"""


def test_offline_ddl_discovery_and_compatibility_rules():
    inv = SchemaDiscoveryAgent().discover_from_ddl(COMPLEX_MYSQL_DDL, database="complex_db")
    assert len(inv.tables) == 3

    report = CompatibilityAgent().assess(inv)
    rule_ids = {f["rule_id"] for f in report["findings"]}

    assert "RESERVED_KEYWORD" in rule_ids          # `order`
    assert "UNSIGNED_BIGINT_RANGE" in rule_ids     # BIGINT UNSIGNED
    assert "DECIMAL_PRECISION_EXCEEDED" in rule_ids  # DECIMAL(40,12)
    assert "ON_UPDATE_CURRENT_TIMESTAMP" in rule_ids
    assert "ENGINE_NOT_INNODB" in rule_ids         # MyISAM
    assert "NO_PRIMARY_KEY" in rule_ids            # keyless_log
    assert "TYPE_UNSUPPORTED" in rule_ids          # POINT
    assert "FK_UNSUPPORTED_DELETE_ACTION" in rule_ids
    assert "FK_ON_UPDATE_ACTION" in rule_ids
    assert report["overall_classification"] == "unsupported"
    assert report["summary"]["pending_approvals"] > 0


def test_ddl_generation_topological_order_and_idempotent_deploy():
    src = FakeSource()
    inv = SchemaDiscoveryAgent().discover(src, database="thales")
    ddl = DDLTransformerAgent().transform(inv)

    # FK parents must precede children: features before products, customers & products before orders
    order = ddl["load_order"]
    assert order.index("features") < order.index("products")
    assert order.index("customers") < order.index("orders")
    assert order.index("products") < order.index("orders")

    # ENUM check constraint generated
    assert "CHECK (status IN ('pending', 'paid', 'shipped', 'cancelled'))" in ddl["full_sql"]

    # Idempotent deployment: 1st run applies all, 2nd run skips all
    tgt = FakeTarget()
    deployer = SchemaDeployerAgent()
    res1 = deployer.deploy(tgt, ddl)
    assert res1["verified"] is True
    assert res1["applied_count"] == ddl["summary"]["statements_total"]
    assert res1["already_present_count"] == 0

    res2 = deployer.deploy(tgt, ddl)
    assert res2["verified"] is True
    assert res2["applied_count"] == 0
    assert res2["already_present_count"] == ddl["summary"]["statements_total"]


def test_seed_mysql_demo_ddl_parses_and_transforms():
    from pathlib import Path

    seed_sql = (Path(__file__).resolve().parents[1] / "seed" / "mysql_demo.sql").read_text(encoding="utf-8")
    inv = SchemaDiscoveryAgent().discover_from_ddl(seed_sql, database="thales")
    assert {t.name for t in inv.tables} == {"features", "customers", "products", "orders"}
    ddl = DDLTransformerAgent().transform(inv)
    assert ddl["summary"]["tables"] == 4
    assert ddl["summary"]["skipped"] == 0
    assert ddl["load_order"].index("features") < ddl["load_order"].index("products")
    assert ddl["load_order"].index("products") < ddl["load_order"].index("orders")
