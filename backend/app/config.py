"""Central configuration. All values come from environment variables / .env (never commit secrets)."""
from __future__ import annotations

from functools import lru_cache

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # --- service ---------------------------------------------------------------
    app_name: str = "Thales MySQL -> Cloud Spanner Migration Control Plane"
    environment: str = "dev"
    log_level: str = "INFO"
    api_key: SecretStr | None = None  # if set, mutating endpoints require X-API-Key
    cors_origins: str = "*"
    # worker  -> jobs are picked up by the separate worker process (docker default)
    # inline  -> jobs run in a background thread of the API process (local dev without worker)
    execution_mode: str = "worker"

    # --- control-plane state store (NOT the source or target database) -------------
    state_db_url: str = "sqlite:///./state.db"

    # --- Neon Realtime (optional live SQL WebSocket push for dashboard) -----------
    neon_realtime_url: str | None = None
    neon_realtime_secret: SecretStr | None = None
    neon_realtime_db: str = "neondb"

    # --- source: MySQL ------------------------------------------------------------
    mysql_host: str = "localhost"
    mysql_port: int = 3306
    mysql_user: str = "root"
    mysql_password: SecretStr = SecretStr("")
    mysql_database: str = "thales"
    mysql_ssl_ca: str | None = None
    mysql_connect_timeout: int = 10
    mysql_read_timeout: int = 600

    # --- target: Cloud Spanner ----------------------------------------------------
    spanner_project: str = ""
    spanner_instance: str = ""
    spanner_database: str = ""
    spanner_emulator_host: str | None = None
    google_application_credentials: str | None = None
    spanner_ddl_timeout_seconds: int = 1200

    # --- bulk migration -----------------------------------------------------------
    bulk_batch_size: int = 2000          # rows per Cloud Spanner commit (auto-capped by 80k mutation limit)
    bulk_fetch_size: int = 5000          # rows fetched per MySQL query (reduces source RTTs & checkpoint writes)
    bulk_workers: int = 6
    bulk_partitions_per_table: int = 8
    bulk_prefetch_enabled: bool = True   # overlap MySQL chunk fetch with Spanner commit via bounded 1-chunk queue
    bulk_max_retries: int = 6
    bulk_retry_base_delay: float = 0.5
    bulk_max_rejects_per_table: int = 100
    spanner_max_mutations: int = 80000
    spanner_max_commit_bytes: int = 50 * 1024 * 1024

    # --- validation ---------------------------------------------------------------
    validation_hash_chunk_size: int = 10000
    validation_hash_workers: int = 6
    validation_sample_size: int = 50
    validation_float_rel_tolerance: float = 1e-9
    validation_max_age_minutes: int = 120
    validation_max_reported_discrepancies: int = 50

    # --- CDC (real-time MySQL binlog replication + status monitoring) ---------------
    cdc_required_for_cutover: bool = False
    cdc_max_lag_seconds: float = 5.0
    cdc_heartbeat_stale_seconds: float = 60.0
    cdc_checkpoint_file: str | None = None  # optional: JSON checkpoint file written/read by CDC
    cdc_min_binlog_retention_seconds: int = 3 * 24 * 3600
    cdc_server_id: int = 100
    cdc_heartbeat_interval_seconds: float = 5.0
    cdc_poll_interval_seconds: float = 0.5
    cdc_max_retries: int = 5
    cdc_retry_base_delay: float = 0.5
    cdc_max_dlq_events: int = 100
    cdc_max_commit_rows: int = 2000             # rows per target commit (also capped by the mutation limit)
    cdc_max_buffered_rows: int = 10000          # larger source transactions are written in several commits
    cdc_group_commit_lag_seconds: float = 2.0   # combine whole transactions into one commit only when this far behind
    cdc_group_commit_max_seconds: float = 1.0   # never hold a finished transaction longer than this
    cdc_checkpoint_interval_seconds: float = 1.0
    cdc_outage_max_seconds: float = 900.0       # wait this long for source/target to return before stopping

    # --- managed CDC for MySQL (Datastream -> Cloud Storage -> consumer) -------------
    datastream_project: str = ""                # default: the Spanner project
    datastream_location: str = ""
    datastream_source_profile: str = ""         # connection profile IDs, created by deploy/managed_cdc
    datastream_destination_profile: str = ""
    cdc_bucket: str = ""
    cdc_bucket_prefix: str = "cdc"              # each migration gets its own folder below this
    cdc_local_files_dir: str | None = None      # read change files from a folder instead (demo and tests)
    cdc_file_rotation_seconds: int = Field(default=15, ge=15, le=60)  # range allowed by Datastream
    cdc_file_rotation_mb: int = 50
    cdc_list_interval_seconds: float = 5.0
    cdc_full_list_interval_seconds: float = 600.0
    cdc_list_lookback_seconds: float = 900.0    # quick listings start this far back
    cdc_max_batch_files: int = 200
    cdc_park_max_seconds: float = 900.0         # a parked key becomes a dead letter after this
    cdc_stream_check_interval_seconds: float = 30.0
    cdc_stream_start_timeout_seconds: float = 900.0
    cdc_probe_table: str | None = None          # source table (id INT PRIMARY KEY, token VARCHAR(64)) for lag probes
    cdc_probe_interval_seconds: float = 30.0
    cdc_schema_check_interval_seconds: float = 60.0
    cdc_row_count_interval_seconds: float = 0.0  # COUNT(*) comparison that finds TRUNCATE; 0 turns it off
    cdc_managed_max_lag_seconds: float = 120.0  # files are closed every 15 to 60 seconds, so 5 s is out of reach

    # --- cutover ------------------------------------------------------------------
    cutover_auto_freeze_source: bool = False  # needs SUPER / SYSTEM_VARIABLES_ADMIN on MySQL
    cutover_operator_timeout_minutes: int = 30
    cutover_drain_timeout_minutes: int = 15

    # --- worker -------------------------------------------------------------------
    worker_poll_interval: float = 1.0
    worker_heartbeat_interval: float = 5.0
    job_stale_after_seconds: float = 90.0
    job_max_attempts: int = 3

    def mysql_dsn_safe(self) -> str:
        """Connection description safe for logs (no password)."""
        return f"mysql://{self.mysql_user}@{self.mysql_host}:{self.mysql_port}/{self.mysql_database}"

    def spanner_path_safe(self) -> str:
        return (
            f"projects/{self.spanner_project}/instances/{self.spanner_instance}/databases/{self.spanner_database}"
            + (" (emulator)" if self.spanner_emulator_host else "")
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
