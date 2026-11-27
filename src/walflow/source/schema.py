"""Schema registry: remembers table shapes and versions them.

pgoutput sends a ``Relation`` message describing a table's columns before the
first change to it in each replication session, and again after any DDL that
changes it. We turn that into a versioned ``Relation``. The version number goes
on every event so consumers can tell "this row was produced under schema v3".

Versions are persisted (via the checkpoint store) so they keep increasing across
restarts instead of resetting to 1.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import structlog

from walflow.source.types import type_name

log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    type_oid: int
    type_mod: int
    is_key: bool

    @property
    def type_name(self) -> str:
        return type_name(self.type_oid)


@dataclass(frozen=True, slots=True)
class Relation:
    oid: int
    schema: str
    name: str
    replica_identity: str  # 'd' default(pk), 'n' nothing, 'f' full, 'i' index
    columns: tuple[Column, ...]
    key_columns: tuple[str, ...]
    version: int

    @property
    def full_name(self) -> str:
        return f"{self.schema}.{self.name}"


def fingerprint(columns: tuple[Column, ...]) -> str:
    raw = ";".join(f"{c.name}:{c.type_oid}:{c.type_mod}:{int(c.is_key)}" for c in columns)
    return hashlib.sha1(raw.encode()).hexdigest()[:16]


class SchemaRegistry:
    def __init__(
        self,
        persisted: dict[str, dict[str, Any]] | None = None,
        key_overrides: dict[str, tuple[str, ...]] | None = None,
        on_change: Callable[[str, int], None] | None = None,
    ) -> None:
        self._on_change = on_change
        # full_name -> {"version": int, "fingerprint": str, "columns": [...]}
        self._state: dict[str, dict[str, Any]] = {k: dict(v) for k, v in (persisted or {}).items()}
        self._key_overrides = key_overrides or {}
        self.dirty = False

    def register(
        self, oid: int, schema: str, name: str, replica_identity: str, columns: tuple[Column, ...]
    ) -> Relation:
        full_name = f"{schema}.{name}"
        fp = fingerprint(columns)
        known = self._state.get(full_name)
        if known is None:
            version = 1
            self.dirty = True
        elif known["fingerprint"] == fp:
            version = int(known["version"])
        else:
            version = int(known["version"]) + 1
            self.dirty = True
            log.info("schema_changed", table=full_name, old_version=known["version"], new_version=version)
            if self._on_change:
                self._on_change(full_name, version)
        if known is None or known["fingerprint"] != fp:
            self._state[full_name] = {
                "version": version,
                "fingerprint": fp,
                "columns": [{"name": c.name, "type": c.type_name, "key": c.is_key} for c in columns],
            }
        key_columns = self._key_overrides.get(full_name) or tuple(c.name for c in columns if c.is_key)
        return Relation(oid, schema, name, replica_identity, columns, key_columns, version)

    def version_of(self, full_name: str) -> int:
        known = self._state.get(full_name)
        return int(known["version"]) if known else 1

    def snapshot(self) -> dict[str, dict[str, Any]]:
        return {k: dict(v) for k, v in self._state.items()}

    def key_override(self, full_name: str) -> tuple[str, ...] | None:
        return self._key_overrides.get(full_name)
