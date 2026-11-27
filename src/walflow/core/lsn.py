"""LSN helpers.

A Log Sequence Number is a 64-bit byte offset into the write-ahead log. Postgres
prints it as two hex halves, e.g. ``16/B374D848``. We keep it as a plain ``int``
internally (cheap to compare/order) and only format it at the edges.
"""

from __future__ import annotations


def parse_lsn(text: str) -> int:
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def format_lsn(lsn: int) -> str:
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"
