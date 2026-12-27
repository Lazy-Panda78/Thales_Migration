"""Connector factories. Tests override these with in-memory fakes via set_factories()."""
from __future__ import annotations

from typing import Any, Callable

from app.config import Settings, get_settings

SourceFactory = Callable[[dict[str, Any]], Any]
TargetFactory = Callable[[dict[str, Any]], Any]
CdcStreamFactory = Callable[..., Any]


def _default_source(migration_options: dict[str, Any]) -> Any:
    from app.connectors.mysql_client import MySQLSource
    from app.services.connection_store import get_effective_source_config

    cfg = get_effective_source_config(overrides=migration_options)
    return MySQLSource.from_config(cfg)


def _default_target(migration_options: dict[str, Any]) -> Any:
    from app.connectors.spanner_client import SpannerTarget
    from app.services.connection_store import get_effective_target_config

    cfg = get_effective_target_config(overrides=migration_options)
    return SpannerTarget.from_config(cfg)


_source_factory: SourceFactory = _default_source
_target_factory: TargetFactory = _default_target
_cdc_stream_factory: CdcStreamFactory | None = None


def set_factories(
    source: SourceFactory | None = None,
    target: TargetFactory | None = None,
    cdc_stream: CdcStreamFactory | None = None,
) -> None:
    global _source_factory, _target_factory, _cdc_stream_factory
    _source_factory = source or _default_source
    _target_factory = target or _default_target
    _cdc_stream_factory = cdc_stream


def make_source(options: dict[str, Any] | None = None) -> Any:
    return _source_factory(options or {})


def make_target(options: dict[str, Any] | None = None) -> Any:
    return _target_factory(options or {})


def get_cdc_stream_factory() -> CdcStreamFactory | None:
    return _cdc_stream_factory
