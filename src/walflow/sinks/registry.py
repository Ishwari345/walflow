"""Sink registry. Add your own sink with ``@register_sink("name")``."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from walflow.config import SinkSettings
from walflow.core.errors import ConfigError
from walflow.core.interfaces import Sink

SinkFactory = Callable[[str, dict[str, Any]], Sink]
_REGISTRY: dict[str, SinkFactory] = {}


def register_sink(type_name: str) -> Callable[[SinkFactory], SinkFactory]:
    def deco(factory: SinkFactory) -> SinkFactory:
        _REGISTRY[type_name] = factory
        return factory

    return deco


def build_sink(settings: SinkSettings) -> Sink:
    # Import for side effects: built-in sinks register themselves.
    from walflow.sinks import file, memory, redis_stream, webhook  # noqa: F401

    try:
        factory = _REGISTRY[settings.type]
    except KeyError:
        raise ConfigError(f"unknown sink type {settings.type!r} (known: {sorted(_REGISTRY)})") from None
    return factory(settings.name, settings.options)
