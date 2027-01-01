"""Pytest fixtures: isolated in-memory state DB + fake source/target connectors + FastAPI TestClient."""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.config import get_settings
from app.connectors.factory import set_factories
from app.db import create_all, init_engine
from app.main import create_app
from tests.cdc_harness import Harness
from tests.managed_harness import ManagedHarness
from tests.fakes import FakeSource, FakeTarget


@pytest.fixture()
def env(monkeypatch, tmp_path):
    db_url = f"sqlite:///{(tmp_path / 'test_state.db').as_posix()}"
    monkeypatch.setenv("STATE_DB_URL", db_url)
    monkeypatch.setenv("EXECUTION_MODE", "inline")
    monkeypatch.setenv("BULK_RETRY_BASE_DELAY", "0.01")
    monkeypatch.setenv("BULK_BATCH_SIZE", "10")
    monkeypatch.setenv("BULK_PARTITIONS_PER_TABLE", "3")
    monkeypatch.setenv("VALIDATION_HASH_CHUNK_SIZE", "15")
    get_settings.cache_clear()
    engine = init_engine(db_url)
    create_all()

    fake_src = FakeSource()
    fake_tgt = FakeTarget()
    set_factories(source=lambda _o: fake_src, target=lambda _o: fake_tgt)

    app = create_app()
    client = TestClient(app)
    yield {"client": client, "source": fake_src, "target": fake_tgt}

    set_factories(None, None)
    engine.dispose()
    get_settings.cache_clear()


@pytest.fixture()
def cdc(env, monkeypatch):
    monkeypatch.setenv("CDC_RETRY_BASE_DELAY", "0.001")
    monkeypatch.setenv("CDC_CHECKPOINT_INTERVAL_SECONDS", "0")
    get_settings.cache_clear()
    return Harness(env)


@pytest.fixture()
def managed(env, monkeypatch, tmp_path):
    """A migration whose changes arrive as Datastream files in a local folder."""
    monkeypatch.setenv("CDC_RETRY_BASE_DELAY", "0.001")
    monkeypatch.setenv("CDC_FULL_LIST_INTERVAL_SECONDS", "0")
    get_settings.cache_clear()
    return ManagedHarness(env, tmp_path / "files")
