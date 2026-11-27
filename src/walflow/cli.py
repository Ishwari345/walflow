"""Command line interface: ``walflow run | check | drop-slot | show-config | version``."""

from __future__ import annotations

import asyncio
import contextlib
import signal
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Annotated

import structlog
import typer
import uvicorn

from walflow import __version__
from walflow.api.app import create_app
from walflow.config import Settings
from walflow.core.errors import WalflowError
from walflow.observability.logging import configure_logging
from walflow.pipeline.engine import Engine
from walflow.source.admin import SourceAdmin

app = typer.Typer(add_completion=False, no_args_is_help=True, help="PostgreSQL change data capture engine.")
ConfigOpt = Annotated[
    Path, typer.Option("--config", "-c", help="Path to the YAML config file.", exists=False)
]

log = structlog.get_logger("walflow.cli")


class _NoSignalServer(uvicorn.Server):
    """uvicorn normally installs its own SIGINT/SIGTERM handlers; the engine owns shutdown instead."""

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:  # uvicorn >= 0.29
        yield


def _load(config: Path) -> Settings:
    try:
        settings = Settings.load(config)
    except WalflowError as exc:
        typer.secho(f"configuration error: {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(2) from exc
    configure_logging(settings.logging.level, settings.logging.json_output)
    return settings


async def _serve(settings: Settings, resnapshot: bool) -> None:
    engine = Engine(settings, resnapshot=resnapshot)
    loop = asyncio.get_running_loop()
    stop_task: asyncio.Task[None] | None = None  # keep a reference: un-referenced tasks can be GC'd mid-run

    def request_stop() -> None:
        nonlocal stop_task
        if stop_task is None:
            log.info("shutdown_requested")
            stop_task = loop.create_task(engine.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, request_stop)

    server: uvicorn.Server | None = None
    api_task: asyncio.Task[None] | None = None
    if settings.api.enabled:
        config = uvicorn.Config(
            create_app(engine, settings), host=settings.api.host, port=settings.api.port,
            log_config=None, access_log=False,
        )  # fmt: skip
        server = _NoSignalServer(config)
        api_task = asyncio.create_task(server.serve())

    try:
        with contextlib.suppress(asyncio.CancelledError):
            await engine.run()
    finally:
        if server is not None and api_task is not None:
            server.should_exit = True
            await api_task


@app.command()
def run(
    config: ConfigOpt,
    resnapshot: Annotated[
        bool, typer.Option(help="Drop the slot and rebuild from a fresh snapshot.")
    ] = False,
) -> None:
    """Start streaming changes."""
    settings = _load(config)
    try:
        asyncio.run(_serve(settings, resnapshot))
    except WalflowError as exc:
        log.error("fatal", error=str(exc))
        raise typer.Exit(1) from exc


@app.command()
def check(config: ConfigOpt) -> None:
    """Verify the source database is ready for logical replication, then exit."""
    settings = _load(config)

    async def go() -> int:
        report = await SourceAdmin(settings.source.dsn).preflight(settings.source)
        for w in report.warnings:
            typer.secho(f"WARN  {w}", fg=typer.colors.YELLOW)
        for e in report.errors:
            typer.secho(f"FAIL  {e}", fg=typer.colors.RED)
        if report.ok:
            typer.secho("OK    source database is ready", fg=typer.colors.GREEN)
        return 0 if report.ok else 1

    raise typer.Exit(asyncio.run(go()))


@app.command("drop-slot")
def drop_slot(
    config: ConfigOpt,
    yes: Annotated[bool, typer.Option("--yes", help="Do not ask for confirmation.")] = False,
) -> None:
    """Drop the replication slot (stops WAL retention; a new run will re-snapshot)."""
    settings = _load(config)
    if not yes:
        typer.confirm(f"Drop replication slot {settings.source.slot!r}?", abort=True)
    dropped = asyncio.run(SourceAdmin(settings.source.dsn).drop_slot(settings.source.slot))
    typer.echo("dropped" if dropped else "slot did not exist")


@app.command("show-config")
def show_config(config: ConfigOpt) -> None:
    """Print the effective configuration (secrets redacted)."""
    settings = _load(config)
    data = settings.model_dump_json(indent=2, by_alias=True)
    import re

    data = re.sub(r'(postgres(?:ql)?://[^:/@"]+:)[^@"]+@', r"\1***@", data)
    data = re.sub(r'("(?:secret|token|salt)":\s*)"[^"]+"', r'\1"***"', data)
    typer.echo(data)


@app.command()
def version() -> None:
    """Print the version."""
    typer.echo(__version__)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(app())
