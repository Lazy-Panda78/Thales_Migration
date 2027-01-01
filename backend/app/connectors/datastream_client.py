"""Controls one Datastream stream. Only this module knows the Datastream and Cloud Monitoring APIs."""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol

_INT32_MAX = 2**31 - 1


@dataclass(frozen=True)
class StreamStatus:
    state: str  # names of datastream_v1.Stream.State, or MISSING
    errors: list[dict[str, str]] = field(default_factory=list)


class StreamControl(Protocol):
    def full_name(self, stream_id: str) -> str: ...
    def status(self, stream_name: str) -> StreamStatus: ...
    def create(self, stream_id: str, *, database: str, tables: Sequence[str], path: str) -> str: ...
    def run_from(self, stream_name: str, log_file: str, log_pos: int) -> None: ...
    def resume(self, stream_name: str) -> None: ...
    def pause(self, stream_name: str) -> None: ...
    def freshness_seconds(self, stream_name: str) -> float | None: ...
    def unsupported_events(self, stream_name: str, since: datetime) -> int: ...


class DatastreamControl:
    def __init__(
        self,
        *,
        project: str,
        location: str,
        source_profile: str,
        destination_profile: str,
        rotation_seconds: int,
        rotation_mb: int,
        credentials: Any = None,
        client: Any = None,
        metrics: Any = None,
        timeout: float = 600.0,
    ):
        from google.cloud import datastream_v1

        self._ds = datastream_v1
        self._project = project
        self._location = location
        self._parent = f"projects/{project}/locations/{location}"
        self._source_profile = f"{self._parent}/connectionProfiles/{source_profile}"
        self._destination_profile = f"{self._parent}/connectionProfiles/{destination_profile}"
        self._rotation = (rotation_seconds, rotation_mb)
        self._credentials = credentials
        self._client = client or datastream_v1.DatastreamClient(credentials=credentials)
        self._metrics = metrics
        self._timeout = timeout

    # ------------------------------------------------------------------ lifecycle
    def full_name(self, stream_id: str) -> str:
        return f"{self._parent}/streams/{stream_id}"

    def status(self, stream_name: str) -> StreamStatus:
        from google.api_core.exceptions import NotFound

        try:
            s = self._client.get_stream(name=stream_name)
        except NotFound:
            return StreamStatus("MISSING")
        return StreamStatus(
            self._ds.Stream.State(s.state).name, [{"reason": e.reason, "message": e.message} for e in s.errors]
        )

    def create(self, stream_id: str, *, database: str, tables: Sequence[str], path: str) -> str:
        """Create the stream without starting it. Existing rows are copied by the bulk loader, not by Datastream."""
        ds = self._ds
        seconds, megabytes = self._rotation
        stream = ds.Stream(
            display_name=stream_id,
            source_config=ds.SourceConfig(
                source_connection_profile=self._source_profile,
                mysql_source_config=ds.MysqlSourceConfig(
                    include_objects=ds.MysqlRdbms(
                        mysql_databases=[
                            ds.MysqlDatabase(database=database, mysql_tables=[ds.MysqlTable(table=t) for t in tables])
                        ]
                    ),
                    binary_log_position=ds.MysqlSourceConfig.BinaryLogPosition(),
                ),
            ),
            destination_config=ds.DestinationConfig(
                destination_connection_profile=self._destination_profile,
                gcs_destination_config=ds.GcsDestinationConfig(
                    path=path,
                    file_rotation_mb=megabytes,
                    file_rotation_interval=timedelta(seconds=seconds),
                    avro_file_format=ds.AvroFileFormat(),
                ),
            ),
            backfill_none=ds.Stream.BackfillNoneStrategy(),
        )
        self._client.create_stream(parent=self._parent, stream=stream, stream_id=stream_id).result(self._timeout)
        return self.full_name(stream_id)

    def run_from(self, stream_name: str, log_file: str, log_pos: int) -> None:
        if log_pos > _INT32_MAX:
            raise ValueError(
                f"Datastream accepts start positions up to {_INT32_MAX}, but the binlog is at {log_pos}. "
                "Run FLUSH BINARY LOGS on the source and try again."
            )
        ds = self._ds
        position = ds.CdcStrategy.SpecificStartPosition(
            mysql_log_position=ds.MysqlLogPosition(log_file=log_file, log_position=log_pos)
        )
        self._client.run_stream(
            request=ds.RunStreamRequest(name=stream_name, cdc_strategy=ds.CdcStrategy(specific_start_position=position))
        ).result(self._timeout)

    def resume(self, stream_name: str) -> None:
        self._set_state(stream_name, self._ds.Stream.State.RUNNING)

    def pause(self, stream_name: str) -> None:
        self._set_state(stream_name, self._ds.Stream.State.PAUSED)

    def delete(self, stream_name: str) -> None:
        self._client.delete_stream(name=stream_name).result(self._timeout)

    def _set_state(self, stream_name: str, state: Any) -> None:
        self._client.update_stream(
            stream=self._ds.Stream(name=stream_name, state=state), update_mask={"paths": ["state"]}
        ).result(self._timeout)

    # ------------------------------------------------------------------ metrics
    def freshness_seconds(self, stream_name: str) -> float | None:
        """Newest value, or None when nothing was reported. 0 can also mean that nothing is arriving."""
        points = self._series(stream_name, "freshness", datetime.now(timezone.utc) - timedelta(minutes=10))
        if not points:
            return None
        newest = max(points, key=lambda p: p.interval.end_time)
        return float(newest.value.double_value or newest.value.int64_value)

    def unsupported_events(self, stream_name: str, since: datetime) -> int:
        return sum(int(p.value.int64_value) for p in self._series(stream_name, "unsupported_event_count", since))

    def _series(self, stream_name: str, metric: str, since: datetime) -> list[Any]:
        from google.cloud import monitoring_v3

        if self._metrics is None:
            self._metrics = monitoring_v3.MetricServiceClient(credentials=self._credentials)
        interval = monitoring_v3.TimeInterval(start_time=since, end_time=datetime.now(timezone.utc))
        stream_id = stream_name.rsplit("/", 1)[-1]
        series = self._metrics.list_time_series(
            request={
                "name": f"projects/{self._project}",
                "filter": (
                    f'metric.type = "datastream.googleapis.com/stream/{metric}" '
                    f'AND resource.labels.stream_id = "{stream_id}" '
                    f'AND resource.labels.location = "{self._location}"'
                ),
                "interval": interval,
                "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
            }
        )
        return [p for s in series for p in s.points]


class LocalStreamControl:
    """Stands in for Datastream when change files come from a local folder: always running until paused."""

    def __init__(self) -> None:
        self.state = "RUNNING"

    def status(self, stream_name: str) -> StreamStatus:
        return StreamStatus(self.state)

    def full_name(self, stream_id: str) -> str:
        return f"local-files/{stream_id}"

    def create(self, stream_id: str, *, database: str, tables: Sequence[str], path: str) -> str:
        return self.full_name(stream_id)

    def run_from(self, stream_name: str, log_file: str, log_pos: int) -> None:
        self.state = "RUNNING"

    def resume(self, stream_name: str) -> None:
        self.state = "RUNNING"

    def pause(self, stream_name: str) -> None:
        self.state = "PAUSED"

    def freshness_seconds(self, stream_name: str) -> float | None:
        return 0.0

    def unsupported_events(self, stream_name: str, since: datetime) -> int:
        return 0
