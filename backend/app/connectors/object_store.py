"""Read-only access to the change files that Datastream writes: Cloud Storage, or a local folder for demos and tests."""
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from tempfile import SpooledTemporaryFile
from typing import IO, Any, Protocol

_IN_MEMORY_BYTES = 32 * 1024 * 1024


@dataclass(frozen=True)
class ObjectInfo:
    name: str
    generation: str  # changes when an object is replaced, so a rewritten file is read again
    size: int
    created_at: datetime


class ObjectStore(Protocol):
    def list(self, prefix: str, start_offset: str | None = None) -> Iterator[ObjectInfo]:
        """Objects below ``prefix`` in name order, optionally from ``start_offset`` on."""
        ...

    def open(self, name: str, generation: str) -> IO[bytes]: ...


class GcsObjectStore:
    def __init__(self, bucket: str, *, project: str | None = None, credentials: Any = None):
        from google.cloud import storage

        self._bucket = storage.Client(project=project or None, credentials=credentials).bucket(bucket)

    def list(self, prefix: str, start_offset: str | None = None) -> Iterator[ObjectInfo]:
        for blob in self._bucket.list_blobs(prefix=prefix, start_offset=start_offset):
            if blob.size and not blob.name.endswith("/"):
                yield ObjectInfo(blob.name, str(blob.generation), int(blob.size), blob.time_created)

    def open(self, name: str, generation: str) -> IO[bytes]:
        out: IO[bytes] = SpooledTemporaryFile(max_size=_IN_MEMORY_BYTES)  # type: ignore[assignment]
        try:
            # Pinning the generation makes a replaced file an error instead of a mix of two versions.
            self._bucket.blob(name, generation=int(generation)).download_to_file(out, checksum="auto")
            out.seek(0)
        except BaseException:
            out.close()
            raise
        return out


class LocalObjectStore:
    def __init__(self, root: str | Path):
        self._root = Path(root).resolve()

    def list(self, prefix: str, start_offset: str | None = None) -> Iterator[ObjectInfo]:
        names = sorted(p.relative_to(self._root).as_posix() for p in self._root.rglob("*.avro"))
        for name in names:
            if name.startswith(prefix) and (start_offset is None or name >= start_offset):
                st = (self._root / name).stat()
                yield ObjectInfo(
                    name, str(st.st_mtime_ns), st.st_size, datetime.fromtimestamp(st.st_mtime, tz=timezone.utc)
                )

    def open(self, name: str, generation: str) -> IO[bytes]:
        path = (self._root / name).resolve()
        if not path.is_relative_to(self._root):
            raise ValueError("Change file is outside the configured folder")
        return path.open("rb")
