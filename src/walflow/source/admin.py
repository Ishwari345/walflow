"""Source-database administration: preflight checks, publication/slot management.

Uses regular (non-replication) connections via psycopg 3 (async).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from walflow.config import SourceSettings, TableSettings
from walflow.core.errors import PreflightError
from walflow.core.lsn import parse_lsn

# Make text output of values identical between the snapshot connection and the walsender, so a
# row looks the same whether it arrived via the initial copy or the live stream.
SESSION_OPTIONS = "-c TimeZone=UTC -c DateStyle=ISO,MDY -c IntervalStyle=postgres -c extra_float_digits=1 -c bytea_output=hex"

DictConn = psycopg.AsyncConnection[dict[str, Any]]

_SYSTEM_SCHEMAS = ("pg_catalog", "information_schema", "pg_toast")


@dataclass(slots=True)
class SlotInfo:
    name: str
    active: bool
    restart_lsn: int | None
    confirmed_flush_lsn: int | None
    wal_status: str | None
    plugin: str | None


@dataclass(slots=True)
class PreflightReport:
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    def raise_if_failed(self) -> None:
        if self.errors:
            raise PreflightError("preflight failed:\n  - " + "\n  - ".join(self.errors))


@dataclass(slots=True)
class ColumnInfo:
    name: str
    type_oid: int
    is_pk: bool


def split_table(name: str) -> tuple[str, str]:
    schema, _, table = name.partition(".")
    return schema, table


class SourceAdmin:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    async def connect(self, *, autocommit: bool = True) -> DictConn:
        return await psycopg.AsyncConnection[dict[str, Any]].connect(
            self.dsn, autocommit=autocommit, row_factory=dict_row, options=SESSION_OPTIONS
        )

    # -- tables ---------------------------------------------------------------------------
    async def resolve_tables(self, source: SourceSettings) -> list[TableSettings]:
        """Concrete table list (expands all_tables)."""
        if not source.all_tables:
            return list(source.tables)
        async with await self.connect() as conn:
            cur = await conn.execute(
                "SELECT schemaname, tablename FROM pg_tables WHERE schemaname <> ALL(%s) ORDER BY 1, 2",
                (list(_SYSTEM_SCHEMAS),),
            )
            rows = await cur.fetchall()
        overrides = {t.name: t for t in source.tables}
        return [
            overrides.get(f"{r['schemaname']}.{r['tablename']}")
            or TableSettings(name=f"{r['schemaname']}.{r['tablename']}")
            for r in rows
        ]

    async def table_columns(self, conn: DictConn, schema: str, table: str) -> list[ColumnInfo]:
        cur = await conn.execute(
            """
            SELECT a.attname AS name, a.atttypid::int AS type_oid,
                   COALESCE(a.attnum = ANY (i.indkey), false) AS is_pk
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
            WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped
            ORDER BY a.attnum
            """,
            (schema, table),
        )
        return [ColumnInfo(r["name"], r["type_oid"], r["is_pk"]) for r in await cur.fetchall()]

    # -- preflight ---------------------------------------------------------------------------
    async def preflight(self, source: SourceSettings) -> PreflightReport:
        report = PreflightReport()
        try:
            conn = await self.connect()
        except psycopg.Error as exc:
            report.errors.append(f"cannot connect to the source database: {exc}")
            return report
        async with conn:
            row = await (
                await conn.execute("SELECT current_setting('server_version_num')::int AS v")
            ).fetchone()
            assert row is not None
            if row["v"] < 120000:
                report.errors.append(f"PostgreSQL 12+ required (found {row['v']})")

            wal_level = (await (await conn.execute("SHOW wal_level")).fetchone() or {}).get("wal_level")
            if wal_level != "logical":
                report.errors.append(
                    f"wal_level is {wal_level!r}, must be 'logical' (set wal_level=logical and restart PostgreSQL)"
                )

            limits = await (
                await conn.execute(
                    """SELECT current_setting('max_replication_slots')::int AS slots,
                              current_setting('max_wal_senders')::int AS senders,
                              (SELECT count(*) FROM pg_replication_slots)::int AS used"""
                )
            ).fetchone()
            assert limits is not None
            if limits["senders"] < 1:
                report.errors.append("max_wal_senders is 0")
            existing = await self.get_slot(source.slot, conn)
            if existing is None and limits["used"] >= limits["slots"]:
                report.errors.append(f"no free replication slots (max_replication_slots={limits['slots']})")

            can_repl = await (
                await conn.execute(
                    "SELECT (rolreplication OR rolsuper) AS ok, current_user AS usr FROM pg_roles WHERE rolname = current_user"
                )
            ).fetchone()
            if not can_repl or not can_repl["ok"]:
                report.errors.append(
                    "the database role needs the REPLICATION attribute (ALTER ROLE ... REPLICATION)"
                )

            if existing is not None and existing.plugin not in (None, "pgoutput"):
                report.errors.append(
                    f"slot {source.slot!r} exists but uses plugin {existing.plugin!r}, not pgoutput"
                )

            for t in await self.resolve_tables(source):
                schema, table = split_table(t.name)
                cols = await self.table_columns(conn, schema, table)
                if not cols:
                    report.errors.append(f"table {t.name} does not exist")
                    continue
                if t.key_columns:
                    missing = set(t.key_columns) - {c.name for c in cols}
                    if missing:
                        report.errors.append(
                            f"{t.name}: key_columns {sorted(missing)} are not columns of the table"
                        )
                    continue
                has_pk = any(c.is_pk for c in cols)
                ri = await (
                    await conn.execute(
                        "SELECT relreplident AS r FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=%s AND c.relname=%s",
                        (schema, table),
                    )
                ).fetchone()
                full = (ri or {}).get("r") == "f" or t.replica_identity == "full"
                if not has_pk and not full:
                    report.errors.append(
                        f"{t.name} has no primary key: UPDATE/DELETE cannot be replicated. Add a primary key, or set "
                        f"replica_identity: full and key_columns for this table"
                    )
                elif not has_pk:
                    report.warnings.append(
                        f"{t.name}: no primary key; relying on key_columns/REPLICA IDENTITY FULL"
                    )

            if not source.manage_publication:
                pub = await (
                    await conn.execute(
                        "SELECT 1 AS x FROM pg_publication WHERE pubname=%s", (source.publication,)
                    )
                ).fetchone()
                if pub is None:
                    report.errors.append(
                        f"publication {source.publication!r} does not exist (manage_publication is false)"
                    )
        return report

    # -- publication / replica identity --------------------------------------------------------
    async def ensure_publication(self, source: SourceSettings) -> None:
        if not source.manage_publication:
            return
        async with await self.connect() as conn:
            row = await (
                await conn.execute(
                    "SELECT puballtables FROM pg_publication WHERE pubname=%s", (source.publication,)
                )
            ).fetchone()
            pub = sql.Identifier(source.publication)
            if source.all_tables:
                if row is None:
                    await conn.execute(sql.SQL("CREATE PUBLICATION {} FOR ALL TABLES").format(pub))
                elif not row["puballtables"]:
                    raise PreflightError(
                        f"publication {source.publication!r} exists but is not FOR ALL TABLES; drop it or change the config"
                    )
                return
            wanted = [split_table(t.name) for t in source.tables]
            tables_sql = sql.SQL(", ").join(sql.Identifier(s, t) for s, t in wanted)
            if row is None:
                await conn.execute(sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(pub, tables_sql))
            elif row["puballtables"]:
                raise PreflightError(
                    f"publication {source.publication!r} is FOR ALL TABLES but config lists tables"
                )
            else:
                have = {
                    (r["schemaname"], r["tablename"])
                    for r in await (
                        await conn.execute(
                            "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname=%s",
                            (source.publication,),
                        )
                    ).fetchall()
                }
                if have != set(wanted):
                    await conn.execute(sql.SQL("ALTER PUBLICATION {} SET TABLE {}").format(pub, tables_sql))

    async def ensure_replica_identity(self, tables: list[TableSettings]) -> None:
        todo = [t for t in tables if t.replica_identity]
        if not todo:
            return
        async with await self.connect() as conn:
            for t in todo:
                schema, table = split_table(t.name)
                mode = sql.SQL("FULL" if t.replica_identity == "full" else "DEFAULT")
                await conn.execute(
                    sql.SQL("ALTER TABLE {} REPLICA IDENTITY {}").format(sql.Identifier(schema, table), mode)
                )

    # -- slots / server state ----------------------------------------------------------------------
    async def get_slot(self, name: str, conn: DictConn | None = None) -> SlotInfo | None:
        async def run(c: DictConn) -> SlotInfo | None:
            r = await (
                await c.execute(
                    """SELECT slot_name, active, restart_lsn::text AS restart_lsn,
                              confirmed_flush_lsn::text AS confirmed_flush_lsn, wal_status, plugin
                       FROM pg_replication_slots WHERE slot_name = %s""",
                    (name,),
                )
            ).fetchone()
            if r is None:
                return None
            return SlotInfo(
                r["slot_name"], r["active"],
                parse_lsn(r["restart_lsn"]) if r["restart_lsn"] else None,
                parse_lsn(r["confirmed_flush_lsn"]) if r["confirmed_flush_lsn"] else None,
                r["wal_status"], r["plugin"],
            )  # fmt: skip

        if conn is not None:
            return await run(conn)
        async with await self.connect() as c:
            return await run(c)

    async def drop_slot(self, name: str) -> bool:
        async with await self.connect() as conn:
            if await self.get_slot(name, conn) is None:
                return False
            await conn.execute("SELECT pg_drop_replication_slot(%s)", (name,))
            return True

    async def current_wal_lsn(self, conn: DictConn | None = None) -> int:
        async def run(c: DictConn) -> int:
            r = await (await c.execute("SELECT pg_current_wal_lsn()::text AS lsn")).fetchone()
            assert r is not None
            return parse_lsn(r["lsn"])

        if conn is not None:
            return await run(conn)
        async with await self.connect() as c:
            return await run(c)

    async def database_name(self) -> str:
        async with await self.connect() as conn:
            r = await (await conn.execute("SELECT current_database() AS d")).fetchone()
            assert r is not None
            return str(r["d"])
