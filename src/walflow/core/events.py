"""The change-event envelope.

Every change (and every snapshot row) becomes one ``Event``. The envelope is the
public contract with consumers, so it is deliberately small and stable:

    {
      "id": "0/16B3A58:3",              # <commit LSN>:<index within transaction>
      "op": "c" | "u" | "d" | "r" | "t",  # create, update, delete, read(snapshot), truncate
      "source": {"schema", "table", "lsn", "txid", "commit_ts", "snapshot"},
      "key": {"id": 42},
      "before": {...} | null,
      "after":  {...} | null,
      "unchanged": ["big_col"],         # TOASTed columns the update did not touch
      "schema_version": 2,
      "ts_ms": 1767000000000
    }

The ``id`` is *deterministic*: replaying the same WAL position produces the same
id, which is what lets consumers (and our Redis sink) de-duplicate after a crash.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import orjson

from walflow.core.lsn import format_lsn, parse_lsn

OPS = {"c": "create", "u": "update", "d": "delete", "r": "read", "t": "truncate"}


@dataclass(slots=True)
class Event:
    op: str
    schema: str
    table: str
    key: dict[str, Any]
    before: dict[str, Any] | None
    after: dict[str, Any] | None
    lsn: int
    seq: int
    txid: int | None = None
    commit_ts: datetime | None = None
    schema_version: int = 1
    unchanged: tuple[str, ...] = ()
    snapshot: bool = False
    # Monotonic timestamp of when the engine first saw the event (internal; not serialised).
    received_mono: float = field(default_factory=time.monotonic, repr=False, compare=False)

    @property
    def id(self) -> str:
        return f"{format_lsn(self.lsn)}:{self.seq}"

    @property
    def full_table(self) -> str:
        return f"{self.schema}.{self.table}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "op": self.op,
            "source": {
                "schema": self.schema,
                "table": self.table,
                "lsn": format_lsn(self.lsn),
                "txid": self.txid,
                "commit_ts": self.commit_ts.isoformat() if self.commit_ts else None,
                "snapshot": self.snapshot,
            },
            "key": self.key,
            "before": self.before,
            "after": self.after,
            "unchanged": list(self.unchanged),
            "schema_version": self.schema_version,
            "ts_ms": int(time.time() * 1000),
        }

    def to_json(self) -> bytes:
        return orjson.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Event:
        lsn_text, seq_text = data["id"].rsplit(":", 1)
        src = data["source"]
        commit_ts = src.get("commit_ts")
        return cls(
            op=data["op"],
            schema=src["schema"],
            table=src["table"],
            key=data["key"],
            before=data.get("before"),
            after=data.get("after"),
            lsn=parse_lsn(lsn_text),
            seq=int(seq_text),
            txid=src.get("txid"),
            commit_ts=datetime.fromisoformat(commit_ts) if commit_ts else None,
            schema_version=data.get("schema_version", 1),
            unchanged=tuple(data.get("unchanged", ())),
            snapshot=bool(src.get("snapshot", False)),
        )

    @classmethod
    def from_json(cls, raw: bytes | str) -> Event:
        return cls.from_dict(orjson.loads(raw))


# Postgres timestamps in the replication protocol are microseconds since 2000-01-01 UTC.
_PG_EPOCH_US = 946_684_800_000_000


def pg_timestamp_to_datetime(micros: int) -> datetime:
    return datetime.fromtimestamp((micros + _PG_EPOCH_US) / 1_000_000, tz=UTC)
