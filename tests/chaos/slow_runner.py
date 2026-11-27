"""Runs the walflow CLI with an extra, deliberately SLOW sink registered via the plugin registry.

The slowness makes a large backlog of received-but-undelivered events exist at the moment
the chaos test sends SIGKILL, which is exactly the situation where a buggy acknowledgement
scheme loses data.
"""

import asyncio
import sys
from typing import Any

from walflow.cli import app
from walflow.core.events import Event
from walflow.core.interfaces import Sink
from walflow.sinks.file import FileSink
from walflow.sinks.registry import register_sink


class SlowFileSink(FileSink):
    async def send_batch(self, events: list[Event]) -> None:
        await asyncio.sleep(0.02 * len(events))  # ~50 events/s per partition
        await super().send_batch(events)


@register_sink("slow_file")
def _slow_file(name: str, options: dict[str, Any]) -> Sink:
    return SlowFileSink(name, str(options["path"]), fsync=True)


if __name__ == "__main__":
    app(["run", "-c", sys.argv[1]])
