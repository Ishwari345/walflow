"""Consistent initial snapshot.

Reads every captured table inside ONE ``REPEATABLE READ`` transaction that has adopted the
snapshot exported at slot creation. Rows are emitted as ``op="r"`` (read) events whose LSN
is the slot's consistent point. Values are fetched via ``col::text`` and decoded with the
same function as streamed values, so a row is represented identically either way.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import psycopg
from psycopg import sql

from walflow.config import TableSettings
from walflow.core.errors import PreflightError
from walflow.core.events import Event
from walflow.source.admin import DictConn, SourceAdmin, split_table
from walflow.source.schema import SchemaRegistry
from walflow.source.types import decode_value

Emit = Callable[[Event], Awaitable[None]]


class Snapshotter:
    def __init__(
        self,
        admin: SourceAdmin,
        tables: list[TableSettings],
        registry: SchemaRegistry,
        batch_size: int = 2000,
    ) -> None:
        self.admin = admin
        self.tables = sorted(tables, key=lambda t: t.name)
        self.registry = registry
        self.batch_size = batch_size
        self.rows = 0

    async def run(self, snapshot_name: str, consistent_lsn: int, emit: Emit) -> int:
        conn = await self.admin.connect(autocommit=False)
        seq = 0
        try:
            await conn.set_isolation_level(psycopg.IsolationLevel.REPEATABLE_READ)
            await conn.set_read_only(True)
            # Must be the first statement of the transaction.
            await conn.execute(sql.SQL("SET TRANSACTION SNAPSHOT {}").format(sql.Literal(snapshot_name)))
            for t in self.tables:
                seq = await self._copy_table(conn, t, consistent_lsn, seq, emit)
            await conn.rollback()  # read-only: nothing to commit
        finally:
            await conn.close()
        return self.rows

    async def _copy_table(self, conn: DictConn, t: TableSettings, lsn: int, seq: int, emit: Emit) -> int:
        schema, table = split_table(t.name)
        cols = await self.admin.table_columns(conn, schema, table)
        key_cols = tuple(t.key_columns or [c.name for c in cols if c.is_pk])
        if not key_cols:
            raise PreflightError(f"{t.name} has no primary key; configure key_columns for it")
        select = sql.SQL("SELECT {} FROM {}").format(
            sql.SQL(", ").join(sql.SQL("{}::text").format(sql.Identifier(c.name)) for c in cols),
            sql.Identifier(schema, table),
        )
        version = self.registry.version_of(t.name)
        async with conn.cursor(name=f"walflow_snap_{abs(hash(t.name)) % 10**8}") as cur:
            cur.itersize = self.batch_size
            await cur.execute(select)
            async for row in cur:
                values = {
                    c.name: (None if raw is None else decode_value(c.type_oid, raw))
                    for c, raw in zip(cols, row.values(), strict=True)
                }
                await emit(
                    Event(
                        op="r", schema=schema, table=table,
                        key={k: values[k] for k in key_cols}, before=None, after=values,
                        lsn=lsn, seq=seq, txid=None, commit_ts=None, schema_version=version, snapshot=True,
                    )
                )  # fmt: skip
                seq += 1
                self.rows += 1
                if seq % 500 == 0:
                    await asyncio.sleep(0)  # let sink workers run during very large copies
        return seq
