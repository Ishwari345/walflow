"""Configuration: YAML file + environment overrides, validated by pydantic.

Precedence (highest first): environment variables > YAML file > defaults.
Env vars use the ``WALFLOW_`` prefix and ``__`` for nesting, e.g.
``WALFLOW_SOURCE__DSN=postgresql://...``. Inside YAML, ``${VAR}`` and
``${VAR:-default}`` are expanded so secrets can stay out of the file.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict

from walflow.core.errors import ConfigError

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):

        def repl(m: re.Match[str]) -> str:
            name, default = m.group(1), m.group(2)
            if name in os.environ:
                return os.environ[name]
            if default is not None:
                return default
            raise ConfigError(f"environment variable {name} is referenced in the config but not set")

        return _ENV_PATTERN.sub(repl, value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TableSettings(_Strict):
    """A captured table, with optional per-table overrides."""

    name: str = Field(description="schema-qualified name, e.g. public.orders")
    key_columns: list[str] | None = Field(
        default=None,
        description="Override the row key (partitioning + event key). Needed for tables "
        "without a primary key or with REPLICA IDENTITY FULL.",
    )
    replica_identity: Literal["default", "full"] | None = Field(
        default=None, description="If set, walflow runs ALTER TABLE ... REPLICA IDENTITY for you."
    )

    @field_validator("name")
    @classmethod
    def _qualified(cls, v: str) -> str:
        if "." not in v:
            return f"public.{v}"
        return v


class SourceSettings(_Strict):
    dsn: str
    slot: str = "walflow"
    publication: str = "walflow_pub"
    tables: list[TableSettings] = Field(default_factory=list)
    all_tables: bool = False
    manage_publication: bool = True
    snapshot: Literal["initial", "never"] = "initial"
    snapshot_batch_size: int = Field(default=2000, ge=1)

    @field_validator("tables", mode="before")
    @classmethod
    def _coerce_tables(cls, v: Any) -> Any:
        return [{"name": t} if isinstance(t, str) else t for t in (v or [])]

    @model_validator(mode="after")
    def _need_tables(self) -> SourceSettings:
        if not self.tables and not self.all_tables:
            raise ValueError("configure source.tables or set source.all_tables: true")
        return self


class CheckpointSettings(_Strict):
    type: Literal["redis", "file", "memory"] = "redis"
    url: str = "redis://localhost:6379/0"
    path: str = "./walflow-checkpoint.json"


class EngineSettings(_Strict):
    partitions: int = Field(default=8, ge=1, le=256)
    partition_queue_size: int = Field(default=1000, ge=1)
    ingest_queue_batches: int = Field(default=8, ge=1)
    reader_batch_size: int = Field(default=256, ge=1)
    checkpoint_interval: float = Field(default=1.0, gt=0)
    status_interval: float = Field(default=1.0, gt=0)
    drain_timeout: float = Field(default=30.0, gt=0)
    reconnect_min_delay: float = Field(default=1.0, gt=0)
    reconnect_max_delay: float = Field(default=30.0, gt=0)
    monitor_interval: float = Field(default=5.0, gt=0)


class RetrySettings(_Strict):
    max_attempts: int = Field(default=5, ge=1)
    base_delay: float = Field(default=0.2, gt=0)
    max_delay: float = Field(default=30.0, gt=0)
    failure_policy: Literal["dlq", "block"] = Field(
        default="dlq",
        description="dlq: after max_attempts park the event in the dead-letter queue and move on "
        "(keeps flowing, may reorder that key). block: retry forever (preserves order, may stall).",
    )
    circuit_failure_threshold: int = Field(default=5, ge=1)
    circuit_reset_timeout: float = Field(default=10.0, gt=0)


class SinkSettings(_Strict):
    name: str
    type: str
    tables: list[str] = Field(default_factory=lambda: ["*"], description="fnmatch patterns on schema.table")
    options: dict[str, Any] = Field(default_factory=dict)
    retry: RetrySettings = Field(default_factory=RetrySettings)


class TransformerSettings(_Strict):
    type: str
    options: dict[str, Any] = Field(default_factory=dict)


class DlqSettings(_Strict):
    type: Literal["redis", "memory"] = "redis"
    url: str | None = Field(default=None, description="defaults to checkpoint.url")
    max_len: int = Field(default=100_000, ge=1)


class ApiSettings(_Strict):
    enabled: bool = True
    host: str = "0.0.0.0"
    port: int = 8080
    token: str | None = Field(default=None, description="If set, mutating endpoints require Bearer auth.")


class LoggingSettings(_Strict):
    level: str = "INFO"
    json_output: bool = Field(default=True, alias="json")

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="WALFLOW_", env_nested_delimiter="__", extra="forbid", populate_by_name=True
    )

    pipeline: str = "default"
    source: SourceSettings
    checkpoint: CheckpointSettings = Field(default_factory=CheckpointSettings)
    engine: EngineSettings = Field(default_factory=EngineSettings)
    transformers: list[TransformerSettings] = Field(default_factory=list)
    sinks: list[SinkSettings]
    dlq: DlqSettings = Field(default_factory=DlqSettings)
    api: ApiSettings = Field(default_factory=ApiSettings)
    logging: LoggingSettings = Field(default_factory=LoggingSettings)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # env beats the YAML (passed as init kwargs)
        return (env_settings, init_settings)

    @model_validator(mode="after")
    def _validate(self) -> Settings:
        names = [s.name for s in self.sinks]
        if len(set(names)) != len(names):
            raise ValueError("sink names must be unique")
        if not self.sinks:
            raise ValueError("at least one sink is required")
        return self

    @property
    def dlq_url(self) -> str:
        return self.dlq.url or self.checkpoint.url

    @classmethod
    def load(cls, path: str | Path | None = None, **overrides: Any) -> Settings:
        data: dict[str, Any] = {}
        if path is not None:
            p = Path(path)
            if not p.exists():
                raise ConfigError(f"config file not found: {p}")
            loaded = yaml.safe_load(p.read_text()) or {}
            if not isinstance(loaded, dict):
                raise ConfigError("config file must contain a YAML mapping")
            data = _expand_env(loaded)
        data.update(overrides)
        try:
            return cls(**data)
        except ConfigError:
            raise
        except Exception as exc:  # pydantic ValidationError -> friendly ConfigError
            raise ConfigError(str(exc)) from exc
