"""Fixtures for tests against a disposable MySQL server and the Cloud Spanner emulator.

Skipped unless CDC_IT_MYSQL_PORT and SPANNER_EMULATOR_HOST are set. MySQL must be on localhost and the tests only create
and drop their own database, so a shared or production server cannot be used by accident. See docs/CDC_CONSISTENCY.md.
"""
from __future__ import annotations

import os
import uuid

import pymysql
import pytest

from app.connectors.mysql_client import MySQLSource
from app.connectors.spanner_client import SpannerTarget, ensure_emulator_database

PROJECT, INSTANCE = "cdc-it", "cdc-it"


def pytest_collection_modifyitems(items):
    ready = os.environ.get("CDC_IT_MYSQL_PORT") and os.environ.get("SPANNER_EMULATOR_HOST")
    for item in items:
        if "integration" in item.path.parts and not ready:
            item.add_marker(pytest.mark.skip(reason="set CDC_IT_MYSQL_PORT and SPANNER_EMULATOR_HOST to run"))


def mysql_args() -> dict:
    return {
        "host": "127.0.0.1",
        "port": int(os.environ["CDC_IT_MYSQL_PORT"]),
        "user": os.environ.get("CDC_IT_MYSQL_USER", "root"),
        "password": os.environ.get("CDC_IT_MYSQL_PASSWORD", ""),
    }


def make_mysql() -> MySQLSource:
    return MySQLSource(**mysql_args(), database=os.environ["CDC_IT_DATABASE"])


def make_spanner() -> SpannerTarget:
    return SpannerTarget(
        PROJECT, INSTANCE, os.environ["CDC_IT_DATABASE"], None, os.environ["SPANNER_EMULATOR_HOST"]
    )


@pytest.fixture()
def databases(monkeypatch):
    """A new, uniquely named database on both sides, removed afterwards."""
    name = f"cdc_it_{uuid.uuid4().hex[:10]}"
    monkeypatch.setenv("CDC_IT_DATABASE", name)
    ensure_emulator_database(PROJECT, INSTANCE, name)
    admin = pymysql.connect(**mysql_args(), autocommit=True)
    with admin.cursor() as cur:
        cur.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4")
        cur.execute(f"USE `{name}`")
    yield admin
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS `{name}`")
    admin.close()
    make_spanner().database.drop()
