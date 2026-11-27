"""Decoder for PostgreSQL's ``pgoutput`` logical replication protocol (v1).

This is the part that talks the wire format directly (no Debezium, no wal2json).
Reference: https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html

Every message is ``<1 byte tag><body>``. Integers are big-endian, strings are
NUL-terminated. A transaction looks like::

    B(egin)  [R(elation)]*  (I|U|D|T)+  C(ommit)

* ``R`` describes a table's columns and is sent before the first change to that
  table in a session (and again after DDL).
* A tuple is ``ncols`` followed by one entry per column: ``n``ull, ``u``nchanged
  TOAST value (not sent), ``t``ext (len + bytes) or ``b``inary.

In proto v1 the server only ships a transaction once it has *committed*, so we
never see rolled-back data and never need to buffer to undo anything.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from walflow.core.errors import ProtocolError
from walflow.core.events import Event, pg_timestamp_to_datetime
from walflow.source.schema import Column, Relation, SchemaRegistry
from walflow.source.types import decode_value

_UNCHANGED = object()  # marker for TOASTed columns the UPDATE did not touch


@dataclass(frozen=True, slots=True)
class TxBegin:
    final_lsn: int
    commit_ts: datetime
    xid: int


@dataclass(frozen=True, slots=True)
class TxCommit:
    commit_lsn: int
    end_lsn: int  # position *after* the commit record: the value to acknowledge
    commit_ts: datetime


DecodedItem = TxBegin | TxCommit | Event


class _Buf:
    """Tiny cursor over a bytes payload."""

    __slots__ = ("buf", "pos")

    def __init__(self, buf: bytes) -> None:
        self.buf = buf
        self.pos = 0

    def u8(self) -> int:
        v = self.buf[self.pos]
        self.pos += 1
        return v

    def _unpack(self, fmt: str, size: int) -> Any:
        (v,) = struct.unpack_from(fmt, self.buf, self.pos)
        self.pos += size
        return v

    def i16(self) -> int:
        return int(self._unpack(">h", 2))

    def i32(self) -> int:
        return int(self._unpack(">i", 4))

    def u32(self) -> int:
        return int(self._unpack(">I", 4))

    def i64(self) -> int:
        return int(self._unpack(">q", 8))

    def u64(self) -> int:
        return int(self._unpack(">Q", 8))

    def raw(self, n: int) -> bytes:
        v = self.buf[self.pos : self.pos + n]
        if len(v) != n:
            raise ProtocolError("truncated pgoutput message")
        self.pos += n
        return v

    def cstring(self) -> str:
        end = self.buf.index(b"\x00", self.pos)
        s = self.buf[self.pos : end].decode("utf-8")
        self.pos = end + 1
        return s


class PgOutputDecoder:
    """Stateful decoder: feed it payloads in order, get events back.

    State: the relation cache (oid -> Relation) and the current transaction's
    header (so each event can carry the commit LSN, xid and a per-transaction
    sequence number, which together form its deterministic id).
    """

    def __init__(self, registry: SchemaRegistry | None = None) -> None:
        self.registry = registry or SchemaRegistry()
        self._relations: dict[int, Relation] = {}
        self._tx: TxBegin | None = None
        self._seq = 0

    # -- public ------------------------------------------------------------------
    def decode(self, payload: bytes) -> list[DecodedItem]:
        if not payload:
            return []
        tag = payload[:1]
        buf = _Buf(payload)
        buf.pos = 1
        try:
            if tag == b"B":
                return [self._begin(buf)]
            if tag == b"C":
                return [self._commit(buf)]
            if tag == b"R":
                self._relation(buf)
                return []
            if tag == b"I":
                return [self._insert(buf)]
            if tag == b"U":
                return [self._update(buf)]
            if tag == b"D":
                return [self._delete(buf)]
            if tag == b"T":
                return self._truncate(buf)
            if tag in (b"Y", b"O", b"M"):  # type / origin / logical message: not needed
                return []
        except (struct.error, IndexError, ValueError, UnicodeDecodeError) as exc:
            raise ProtocolError(f"malformed pgoutput message {tag!r}: {exc}") from exc
        raise ProtocolError(f"unknown pgoutput message tag {tag!r}")

    # -- message handlers ----------------------------------------------------------
    def _begin(self, buf: _Buf) -> TxBegin:
        final_lsn = buf.u64()
        ts = pg_timestamp_to_datetime(buf.i64())
        xid = buf.u32()
        self._tx = TxBegin(final_lsn, ts, xid)
        self._seq = 0
        return self._tx

    def _commit(self, buf: _Buf) -> TxCommit:
        buf.u8()  # flags (unused)
        commit_lsn = buf.u64()
        end_lsn = buf.u64()
        ts = pg_timestamp_to_datetime(buf.i64())
        self._tx = None
        return TxCommit(commit_lsn, end_lsn, ts)

    def _relation(self, buf: _Buf) -> None:
        oid = buf.u32()
        schema = buf.cstring()
        name = buf.cstring()
        replica_identity = chr(buf.u8())
        ncols = buf.i16()
        columns = []
        for _ in range(ncols):
            flags = buf.u8()
            col_name = buf.cstring()
            type_oid = buf.u32()
            type_mod = buf.i32()
            columns.append(Column(col_name, type_oid, type_mod, bool(flags & 1)))
        self._relations[oid] = self.registry.register(oid, schema, name, replica_identity, tuple(columns))

    def _insert(self, buf: _Buf) -> Event:
        rel = self._rel(buf.u32())
        if buf.u8() != ord("N"):
            raise ProtocolError("INSERT without new tuple")
        new = self._tuple(buf, rel)
        return self._event("c", rel, None, new)

    def _update(self, buf: _Buf) -> Event:
        rel = self._rel(buf.u32())
        old: dict[str, Any] | None = None
        marker = buf.u8()
        if marker in (ord("K"), ord("O")):  # old key / old full row
            old = self._tuple(buf, rel)
            marker = buf.u8()
        if marker != ord("N"):
            raise ProtocolError("UPDATE without new tuple")
        new = self._tuple(buf, rel)
        return self._event("u", rel, old, new)

    def _delete(self, buf: _Buf) -> Event:
        rel = self._rel(buf.u32())
        marker = buf.u8()
        if marker not in (ord("K"), ord("O")):
            raise ProtocolError("DELETE without old tuple")
        old = self._tuple(buf, rel)
        return self._event("d", rel, old, None)

    def _truncate(self, buf: _Buf) -> list[DecodedItem]:
        n = buf.i32()
        buf.u8()  # option bits (CASCADE / RESTART IDENTITY)
        events: list[DecodedItem] = []
        for _ in range(n):
            rel = self._rel(buf.u32())
            events.append(self._event("t", rel, None, None))
        return events

    # -- helpers ---------------------------------------------------------------------
    def _rel(self, oid: int) -> Relation:
        try:
            return self._relations[oid]
        except KeyError:
            raise ProtocolError(f"change for unknown relation oid {oid} (missing Relation message)") from None

    def _tuple(self, buf: _Buf, rel: Relation) -> dict[str, Any]:
        ncols = buf.i16()
        if ncols != len(rel.columns):
            raise ProtocolError(
                f"tuple has {ncols} columns but relation {rel.full_name} has {len(rel.columns)}"
            )
        row: dict[str, Any] = {}
        for col in rel.columns:
            kind = buf.u8()
            if kind == ord("n"):
                row[col.name] = None
            elif kind == ord("u"):
                row[col.name] = _UNCHANGED
            elif kind in (ord("t"), ord("b")):
                length = buf.i32()
                data = buf.raw(length)
                if kind == ord("b"):
                    row[col.name] = "\\x" + data.hex()
                else:
                    row[col.name] = decode_value(col.type_oid, data.decode("utf-8"))
            else:
                raise ProtocolError(f"unknown tuple column kind {chr(kind)!r}")
        return row

    def _event(
        self,
        op: str,
        rel: Relation,
        old: dict[str, Any] | None,
        new: dict[str, Any] | None,
    ) -> Event:
        tx = self._tx
        if tx is None:
            raise ProtocolError("change received outside a transaction")

        if old is not None:
            old = {k: v for k, v in old.items() if v is not _UNCHANGED}

        unchanged: tuple[str, ...] = ()
        if new is not None:
            unchanged = tuple(k for k, v in new.items() if v is _UNCHANGED)
            if unchanged:
                new = {k: v for k, v in new.items() if v is not _UNCHANGED}

        key = self._key(rel, new, old, op)
        seq = self._seq
        self._seq += 1
        return Event(
            op=op,
            schema=rel.schema,
            table=rel.name,
            key=key,
            before=old,
            after=new,
            lsn=tx.final_lsn,
            seq=seq,
            txid=tx.xid,
            commit_ts=tx.commit_ts,
            schema_version=rel.version,
            unchanged=unchanged,
        )

    @staticmethod
    def _key(
        rel: Relation, new: dict[str, Any] | None, old: dict[str, Any] | None, op: str
    ) -> dict[str, Any]:
        if op == "t":
            return {}
        # Prefer the NEW row: after a primary-key UPDATE the new key identifies the row now.
        # Fall back to the old tuple for deletes, or for key columns an update left untouched.
        key: dict[str, Any] = {}
        for name in rel.key_columns:
            for source in (new, old):
                if source is not None and name in source and source[name] is not _UNCHANGED:
                    key[name] = source[name]
                    break
        return key
