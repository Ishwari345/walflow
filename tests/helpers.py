"""Builders that produce raw pgoutput (protocol v1) messages, per the PostgreSQL docs.

Used to test the decoder against the *specification* without needing a database.
"""

from __future__ import annotations

import struct

UNCHANGED = object()


def _cstr(s: str) -> bytes:
    return s.encode() + b"\x00"


def begin(final_lsn: int, xid: int = 100, ts_us: int = 0) -> bytes:
    return b"B" + struct.pack(">QqI", final_lsn, ts_us, xid)


def commit(commit_lsn: int, end_lsn: int, ts_us: int = 0) -> bytes:
    return b"C" + struct.pack(">BQQq", 0, commit_lsn, end_lsn, ts_us)


def relation(
    oid: int,
    schema: str,
    name: str,
    columns: list[tuple[str, int, bool]],
    replident: str = "d",
) -> bytes:
    out = b"R" + struct.pack(">I", oid) + _cstr(schema) + _cstr(name) + replident.encode()
    out += struct.pack(">h", len(columns))
    for col_name, type_oid, is_key in columns:
        out += struct.pack(">B", 1 if is_key else 0) + _cstr(col_name) + struct.pack(">Ii", type_oid, -1)
    return out


def tuple_data(values: list[object]) -> bytes:
    out = struct.pack(">h", len(values))
    for v in values:
        if v is None:
            out += b"n"
        elif v is UNCHANGED:
            out += b"u"
        else:
            data = str(v).encode()
            out += b"t" + struct.pack(">i", len(data)) + data
    return out


def insert(oid: int, values: list[object]) -> bytes:
    return b"I" + struct.pack(">I", oid) + b"N" + tuple_data(values)


def update(oid: int, new: list[object], old: list[object] | None = None, old_kind: str = "O") -> bytes:
    out = b"U" + struct.pack(">I", oid)
    if old is not None:
        out += old_kind.encode() + tuple_data(old)
    return out + b"N" + tuple_data(new)


def delete(oid: int, old: list[object], kind: str = "K") -> bytes:
    return b"D" + struct.pack(">I", oid) + kind.encode() + tuple_data(old)


def truncate(oids: list[int]) -> bytes:
    return b"T" + struct.pack(">iB", len(oids), 0) + b"".join(struct.pack(">I", o) for o in oids)


# type OIDs used in tests
INT4, TEXT, BOOL, NUMERIC, JSONB, FLOAT8, TIMESTAMPTZ = 23, 25, 16, 1700, 3802, 701, 1184
