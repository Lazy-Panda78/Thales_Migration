"""Tests for runtime MySQL Workbench & Cloud Spanner connection setup APIs."""
from __future__ import annotations

import json

from app.services.connection_store import get_effective_source_config, get_effective_target_config


def test_source_connection_save_preserve_password_and_never_leak(env):
    c = env["client"]

    # Save MySQL Workbench connection
    r = c.put(
        "/api/connections/source",
        json={
            "host": "10.20.30.40",
            "port": 3307,
            "user": "thales_user",
            "password": "super-secret-password",
            "database": "b2b_software_migration",
            "ssl_enabled": True,
        },
    )
    assert r.status_code == 200
    body = r.json()
    assert body["saved"] is True
    assert body["source"]["origin"] == "ui_saved"
    assert body["source"]["host"] == "10.20.30.40"
    assert body["source"]["port"] == 3307
    assert body["source"]["has_password"] is True
    assert body["source"]["tls"] is True
    assert "password" not in body["source"]

    # Updating database without sending password must preserve stored password
    r2 = c.put(
        "/api/connections/source",
        json={"host": "10.20.30.40", "port": 3307, "user": "thales_user", "database": "thales_prod"},
    )
    assert r2.status_code == 200
    eff = get_effective_source_config()
    assert eff["database"] == "thales_prod"
    assert eff["password"] == "super-secret-password"

    # GET /info never exposes password
    info = c.get("/api/connections/info").json()
    assert "password" not in info["source"]
    assert info["source"]["database"] == "thales_prod"

    # List databases endpoint works
    dbs = c.post("/api/connections/source/databases", json={"host": "10.20.30.40"}).json()
    assert dbs["ok"] is True
    assert "b2b_software_migration" in dbs["databases"]


def test_target_connection_service_account_validation_and_migration_inheritance(env):
    c = env["client"]

    # Reject invalid service account JSON
    bad = c.put(
        "/api/connections/target",
        json={"auth_mode": "service_account_json", "credentials_json": '{"not": "valid"}'},
    )
    assert bad.status_code == 400

    fake_sa = json.dumps(
        {
            "type": "service_account",
            "project_id": "test-gcp-project",
            "client_email": "migrator@test-gcp-project.iam.gserviceaccount.com",
            "private_key": "dummy-private-key-for-unit-test",
        }
    )
    ok = c.put(
        "/api/connections/target",
        json={
            "instance": "test-spanner-instance",
            "database": "test_target_db",
            "auth_mode": "service_account_json",
            "credentials_json": fake_sa,
        },
    )
    assert ok.status_code == 200
    tgt = ok.json()["target"]
    assert tgt["origin"] == "ui_saved"
    assert tgt["project"] == "test-gcp-project"
    assert tgt["has_credentials_json"] is True
    assert tgt["service_account_email"] == "migrator@test-gcp-project.iam.gserviceaccount.com"
    assert "private_key" not in json.dumps(tgt)

    # Effective internal config holds parsed credentials_info
    eff_t = get_effective_target_config()
    assert eff_t["credentials_info"]["client_email"] == "migrator@test-gcp-project.iam.gserviceaccount.com"

    # New migration automatically inherits saved source & target databases/instance
    c.put("/api/connections/source", json={"database": "test_source_db"})
    mig = c.post("/api/migrations", json={"name": "inherited-mig"}).json()
    assert mig["source_database"] == "test_source_db"
    assert mig["target_instance"] == "test-spanner-instance"
    assert mig["target_database"] == "test_target_db"

    # Manual OAuth fields mode (no JSON required)
    om = c.put(
        "/api/connections/target",
        json={
            "project": "test-gcp-project",
            "instance": "test-spanner-instance",
            "database": "test_target_db",
            "auth_mode": "oauth_manual",
            "oauth_client_id": "12345.apps.googleusercontent.com",
            "oauth_client_secret": "test-secret",
            "oauth_refresh_token": "1//test-refresh-token",
        },
    )
    assert om.status_code == 200
    om_t = om.json()["target"]
    assert om_t["auth_mode"] == "oauth_manual"
    assert om_t["oauth_client_id"] == "12345.apps.googleusercontent.com"
    assert om_t["has_oauth_secret"] is True
    assert om_t["has_oauth_refresh_token"] is True
    assert "test-secret" not in json.dumps(om_t)
    assert "test-refresh-token" not in json.dumps(om_t)

    # Reset restores .env defaults
    rst = c.post("/api/connections/reset")
    assert rst.status_code == 200
    assert rst.json()["source"]["origin"] == "env"
    assert rst.json()["target"]["origin"] == "env"


def test_integrated_dashboard_assets_served(env):
    c = env["client"]
    root = c.get("/")
    assert root.status_code == 200
    assert "/static/app.js" in root.text
    assert "/static/control.js" in root.text
    for asset in (
        "/static/style.css",
        "/static/neon-realtime.bundle.js",
        "/static/icons.js",
        "/static/motion.js",
        "/static/control.js",
        "/static/app.js",
        "/static/thales.webp",
        "/static/mysql.webp",
        "/static/mark.svg",
        "/static/Regular.ttf",
        "/static/Bold.ttf",
    ):
        resp = c.get(asset)
        assert resp.status_code == 200 and len(resp.content) > 0, f"Missing static asset: {asset}"


def test_neon_realtime_sealing_and_secret_hygiene(env):
    import base64
    from app.services.neon_realtime import seal_live_query

    fake_secret = "nrt_live_1" + base64.urlsafe_b64encode(b"\x11" * 32).rstrip(b"=").decode("ascii")
    sealed = seal_live_query("SELECT id, state FROM migrations WHERE id = $1", [(25, "mig123")], secret=fake_secret, database="neondb")
    parts = sealed["capability"].split(".")
    assert len(parts) == 5 and parts[1] == ""
    assert len(sealed["queryFingerprint"]) == 64
    assert sealed["expiresAt"] > sealed["issuedAt"]
    assert fake_secret not in sealed["capability"]


def test_health_and_api_key_guard(env, monkeypatch):
    from app.config import get_settings

    c = env["client"]

    # /health always responds cleanly without requiring DB mutations
    h = c.get("/health")
    assert h.status_code == 200
    assert h.json()["status"] == "ok"
    assert h.json()["execution_mode"] == "inline"

    # Empty API_KEY="" in .env must NOT lock out mutating endpoints
    monkeypatch.setenv("API_KEY", "")
    get_settings.cache_clear()
    r_empty = c.put("/api/connections/source", json={"host": "10.0.0.1"})
    assert r_empty.status_code == 200

    # Non-empty API_KEY must require matching X-API-Key header
    monkeypatch.setenv("API_KEY", "top-secret-deploy-key")
    get_settings.cache_clear()
    assert c.put("/api/connections/source", json={"host": "10.0.0.2"}).status_code == 401
    assert c.put(
        "/api/connections/source",
        json={"host": "10.0.0.2"},
        headers={"X-API-Key": "wrong-key"},
    ).status_code == 401
    assert c.put(
        "/api/connections/source",
        json={"host": "10.0.0.2"},
        headers={"X-API-Key": "top-secret-deploy-key"},
    ).status_code == 200

    # Cleanup
    monkeypatch.delenv("API_KEY", raising=False)
    get_settings.cache_clear()


def test_oauth_callback_url_uses_public_host_behind_https_proxy(env):
    c = env["client"]
    resp = c.post(
        "/api/connections/target/oauth/start",
        json={
            "project": "demo-proj",
            "instance": "demo-inst",
            "database": "demo-db",
            "oauth_client_id": "client-123.apps.googleusercontent.com",
            "oauth_client_secret": "client-secret-xyz",
        },
        headers={"Host": "migrate.example.com"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["redirect_uri"].endswith("/api/connections/target/oauth/callback")
    assert "migrate.example.com" in body["redirect_uri"]
    assert "localhost:8085" not in body["redirect_uri"]


