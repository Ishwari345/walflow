"""JSON-lines file sink: one event per line, durable (fsync) by default.

Great for debugging, audit trails and as a replayable event log. Rotates by size.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any

from walflow.core.errors import ConfigError, RetryableSinkError
from walflow.core.events import Event
from walflow.core.interfaces import Sink
from walflow.sinks.registry import register_sink


class FileSink(Sink):
    """options: path (required), fsync (default true), rotate_mb (default 0 = never)"""

    max_batch_size = 500

    def __init__(self, name: str, path: str, *, fsync: bool = True, rotate_mb: float = 0) -> None:
        super().__init__(name)
        self.path = Path(path)
        self.fsync = fsync
        self.rotate_bytes = int(rotate_mb * 1024 * 1024)
        self._fh: Any = None
        self._lock = asyncio.Lock()  # partitions share one file: serialise appends

    async def start(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("ab")

    def _write(self, payload: bytes) -> None:
        assert self._fh is not None
        if (
            self.rotate_bytes
            and self._fh.tell() + len(payload) > self.rotate_bytes > 0
            and self._fh.tell() > 0
        ):
            self._fh.close()
            n = 1
            while self.path.with_name(f"{self.path.name}.{n}").exists():
                n += 1
            os.replace(self.path, self.path.with_name(f"{self.path.name}.{n}"))
            self._fh = self.path.open("ab")
        self._fh.write(payload)
        self._fh.flush()
        if self.fsync:
            os.fsync(self._fh.fileno())

    async def send_batch(self, events: list[Event]) -> None:
        payload = b"".join(e.to_json() + b"\n" for e in events)
        try:
            async with self._lock:
                await asyncio.to_thread(self._write, payload)
        except OSError as exc:
            raise RetryableSinkError(f"file write failed: {exc}") from exc

    async def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None


@register_sink("file")
def _file(name: str, options: dict[str, Any]) -> Sink:
    if "path" not in options:
        raise ConfigError(f"sink {name!r}: option 'path' is required")
    return FileSink(
        name,
        str(options["path"]),
        fsync=bool(options.get("fsync", True)),
        rotate_mb=float(options.get("rotate_mb", 0)),
    )
