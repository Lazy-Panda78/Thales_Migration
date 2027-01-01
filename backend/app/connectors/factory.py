"""Connector factories. Tests override these with in-memory fakes via set_factories()."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from app.config import Settings, get_settings

SourceFactory = Callable[[dict[str, Any]], Any]
TargetFactory = Callable[[dict[str, Any]], Any]
CdcStreamFactory = Callable[..., Any]


@dataclass(frozen=True)
class ManagedCdcPipeline:
    """Where change files come from and how the stream that writes them is controlled."""

    store: Any  # ObjectStore
    control: Any  # StreamControl
    local: bool = False


PipelineFactory = Callable[[dict[str, Any]], ManagedCdcPipeline]


def _default_source(migration_options: dict[str, Any]) -> Any:
    from app.services.connection_store import get_effective_source_config, normalize_source_engine

    cfg = get_effective_source_config(overrides=migration_options)
    engine = normalize_source_engine(cfg.get("engine"))
    if engine == "postgresql":
        from app.connectors.postgres_client import PostgresSource

        return PostgresSource.from_config(cfg)
    if engine == "sqlite":
        from app.connectors.sqlite_client import SQLiteSource

        return SQLiteSource.from_config(cfg)
    if engine == "mssql":
        from app.connectors.mssql_client import MSSQLSource

        return MSSQLSource.from_config(cfg)
    if engine == "oracle":
        from app.connectors.oracle_client import OracleSource

        return OracleSource.from_config(cfg)

    from app.connectors.mysql_client import MySQLSource

    return MySQLSource.from_config(cfg)


def _default_target(migration_options: dict[str, Any]) -> Any:
    from app.connectors.spanner_client import SpannerTarget
    from app.services.connection_store import get_effective_target_config

    cfg = get_effective_target_config(overrides=migration_options)
    return SpannerTarget.from_config(cfg)


def _default_pipeline(migration_options: dict[str, Any]) -> ManagedCdcPipeline:
    from app.connectors.datastream_client import DatastreamControl, LocalStreamControl
    from app.connectors.object_store import GcsObjectStore, LocalObjectStore
    from app.services.connection_store import get_effective_target_config, load_google_credentials

    cfg = get_settings()
    if cfg.cdc_local_files_dir:
        return ManagedCdcPipeline(LocalObjectStore(cfg.cdc_local_files_dir), LocalStreamControl(), local=True)
    target = get_effective_target_config(overrides=migration_options)
    project = cfg.datastream_project or target.get("project") or cfg.spanner_project
    credentials = load_google_credentials(target)
    return ManagedCdcPipeline(
        GcsObjectStore(cfg.cdc_bucket, project=project, credentials=credentials),
        DatastreamControl(
            project=project,
            location=cfg.datastream_location,
            source_profile=cfg.datastream_source_profile,
            destination_profile=cfg.datastream_destination_profile,
            rotation_seconds=cfg.cdc_file_rotation_seconds,
            rotation_mb=cfg.cdc_file_rotation_mb,
            credentials=credentials,
        ),
    )


def managed_cdc_configured() -> bool:
    """True when MySQL changes come from Datastream (or, for demos and tests, from a local folder)."""
    cfg = get_settings()
    return _pipeline_factory is not _default_pipeline or bool(cfg.cdc_local_files_dir) or all(
        (cfg.cdc_bucket, cfg.datastream_location, cfg.datastream_source_profile, cfg.datastream_destination_profile)
    )


def uses_managed_cdc(source: Any) -> bool:
    """MySQL can use Datastream. Other engines keep the polling snapshot comparison."""
    return str(getattr(source, "engine", "mysql") or "mysql").lower() in ("mysql", "mariadb") and managed_cdc_configured()


def can_replicate(source: Any) -> bool:
    engine = str(getattr(source, "engine", "mysql") or "mysql").lower()
    return engine not in ("mysql", "mariadb") or managed_cdc_configured() or _cdc_stream_factory is not None


_pipeline_factory: PipelineFactory = _default_pipeline
_source_factory: SourceFactory = _default_source
_target_factory: TargetFactory = _default_target
_cdc_stream_factory: CdcStreamFactory | None = None


def set_factories(
    source: SourceFactory | None = None,
    target: TargetFactory | None = None,
    cdc_stream: CdcStreamFactory | None = None,
    pipeline: PipelineFactory | None = None,
) -> None:
    global _source_factory, _target_factory, _cdc_stream_factory, _pipeline_factory
    _pipeline_factory = pipeline or _default_pipeline
    _source_factory = source or _default_source
    _target_factory = target or _default_target
    _cdc_stream_factory = cdc_stream


def make_source(options: dict[str, Any] | None = None) -> Any:
    return _source_factory(options or {})


def make_target(options: dict[str, Any] | None = None) -> Any:
    return _target_factory(options or {})


def make_cdc_pipeline(options: dict[str, Any] | None = None) -> ManagedCdcPipeline:
    return _pipeline_factory(options or {})


def get_cdc_stream_factory() -> CdcStreamFactory | None:
    return _cdc_stream_factory
