"""Replication-slot creation with an exported snapshot.

Why this is special
-------------------
``CREATE_REPLICATION_SLOT ... EXPORT_SNAPSHOT`` atomically (a) creates the slot at a
*consistent point* LSN and (b) exports a snapshot of the database exactly as of that LSN.
A second connection can adopt that snapshot (``SET TRANSACTION SNAPSHOT``) and read the
tables as they were at that instant; the slot will then stream everything committed *after*
it. Snapshot + stream therefore join with no gap and no overlap.

The exported snapshot only lives while this replication connection stays open and idle, so
the caller must keep ``SlotCreation`` alive until the snapshot read has finished.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from typing import Any

import psycopg2
import psycopg2.extensions
import psycopg2.extras

from walflow.core.errors import SourceError
from walflow.core.lsn import parse_lsn
from walflow.source.admin import SESSION_OPTIONS


@dataclass(slots=True)
class SlotCreation:
    consistent_point: int
    snapshot_name: str | None
    _conn: Any

    def close(self) -> None:
        with contextlib.suppress(Exception):  # best effort
            self._conn.close()


def _create_slot_blocking(dsn: str, slot: str, export_snapshot: bool) -> SlotCreation:
    conn = psycopg2.connect(
        dsn, connection_factory=psycopg2.extras.LogicalReplicationConnection, options=SESSION_OPTIONS
    )
    try:
        cur = conn.cursor()
        name = psycopg2.extensions.quote_ident(slot, conn)
        mode = "EXPORT_SNAPSHOT" if export_snapshot else "NOEXPORT_SNAPSHOT"
        cur.execute(f"CREATE_REPLICATION_SLOT {name} LOGICAL pgoutput {mode}")
        row = cur.fetchone()
        assert row is not None
        # (slot_name, consistent_point, snapshot_name | None, output_plugin)
        return SlotCreation(parse_lsn(row[1]), row[2] if export_snapshot else None, conn)
    except psycopg2.Error as exc:
        conn.close()
        raise SourceError(f"could not create replication slot {slot!r}: {exc}") from exc


async def create_slot(dsn: str, slot: str, *, export_snapshot: bool) -> SlotCreation:
    return await asyncio.to_thread(_create_slot_blocking, dsn, slot, export_snapshot)
