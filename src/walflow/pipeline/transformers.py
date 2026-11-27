"""Built-in transformers + registry.

A transformer receives each event once, *before* fan-out to sinks, and returns the
(possibly modified) event or ``None`` to drop it. Typical uses: keep PII out of
downstream systems, drop noisy tables.
"""

from __future__ import annotations

import fnmatch
import hashlib
import hmac
from collections.abc import Callable
from typing import Any

from walflow.config import TransformerSettings
from walflow.core.errors import ConfigError
from walflow.core.events import Event
from walflow.core.interfaces import Transformer

_REGISTRY: dict[str, Callable[[dict[str, Any]], Transformer]] = {}


def register_transformer(
    name: str,
) -> Callable[[Callable[[dict[str, Any]], Transformer]], Callable[[dict[str, Any]], Transformer]]:
    def deco(factory: Callable[[dict[str, Any]], Transformer]) -> Callable[[dict[str, Any]], Transformer]:
        _REGISTRY[name] = factory
        return factory

    return deco


def matches(patterns: list[str], full_table: str) -> bool:
    return any(fnmatch.fnmatchcase(full_table, p) for p in patterns)


@register_transformer("table_filter")
class TableFilter(Transformer):
    """options: include: [patterns] (default all), exclude: [patterns]"""

    def __init__(self, options: dict[str, Any]) -> None:
        self.include: list[str] = list(options.get("include", ["*"]))
        self.exclude: list[str] = list(options.get("exclude", []))

    def apply(self, event: Event) -> Event | None:
        name = event.full_table
        if not matches(self.include, name) or matches(self.exclude, name):
            return None
        return event


@register_transformer("drop_columns")
class DropColumns(Transformer):
    """options: columns: {"public.users": ["password_hash", ...]}"""

    def __init__(self, options: dict[str, Any]) -> None:
        self.columns: dict[str, list[str]] = dict(options.get("columns", {}))

    def apply(self, event: Event) -> Event | None:
        for pattern, cols in self.columns.items():
            if fnmatch.fnmatchcase(event.full_table, pattern):
                for image in (event.before, event.after):
                    if image:
                        for c in cols:
                            image.pop(c, None)
        return event


@register_transformer("mask_columns")
class MaskColumns(Transformer):
    """Replace sensitive values but keep the column present.

    options:
      columns: {"public.users": ["email", "phone"]}
      mode: hash | redact | null     (default hash)
      salt: secret used for the HMAC when mode=hash

    ``hash`` is deterministic, so equal inputs stay equal (consumers can still join / count
    distinct) without seeing the value. Key columns are never masked: that would change the
    event key and break per-key ordering.
    """

    def __init__(self, options: dict[str, Any]) -> None:
        self.columns: dict[str, list[str]] = dict(options.get("columns", {}))
        self.mode: str = options.get("mode", "hash")
        if self.mode not in ("hash", "redact", "null"):
            raise ConfigError(f"mask_columns: unknown mode {self.mode!r}")
        self._salt = str(options.get("salt", "")).encode()

    def _mask(self, value: Any) -> Any:
        if value is None or self.mode == "null":
            return None
        if self.mode == "redact":
            return "***"
        return hmac.new(self._salt, str(value).encode(), hashlib.sha256).hexdigest()[:16]

    def apply(self, event: Event) -> Event | None:
        for pattern, cols in self.columns.items():
            if not fnmatch.fnmatchcase(event.full_table, pattern):
                continue
            for image in (event.before, event.after):
                if not image:
                    continue
                for c in cols:
                    if c in image and c not in event.key:
                        image[c] = self._mask(image[c])
        return event


def build_transformers(settings: list[TransformerSettings]) -> list[Transformer]:
    out: list[Transformer] = []
    for t in settings:
        try:
            factory = _REGISTRY[t.type]
        except KeyError:
            raise ConfigError(f"unknown transformer type {t.type!r} (known: {sorted(_REGISTRY)})") from None
        out.append(factory(t.options))
    return out
