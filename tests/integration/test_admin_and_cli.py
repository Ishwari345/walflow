import pytest
from typer.testing import CliRunner

from tests.conftest import PG_DSN
from walflow.cli import app
from walflow.core.errors import PreflightError
from walflow.source.admin import SourceAdmin

pytestmark = pytest.mark.integration


async def test_preflight_ok_and_each_failure_is_actionable(env):
    t = env.create_items_table()
    admin = SourceAdmin(env.dsn)
    assert (await admin.preflight(env.settings([t]).source)).ok

    rep = await admin.preflight(env.settings(["does_not_exist"]).source)
    assert any("does not exist" in e for e in rep.errors)

    bad_key = env.settings([t], source={"tables": [{"name": f"public.{t}", "key_columns": ["nope"]}]}).source
    assert any("not columns" in e for e in (await admin.preflight(bad_key)).errors)

    no_pub = env.settings([t], source={"manage_publication": False}).source
    assert any("publication" in e for e in (await admin.preflight(no_pub)).errors)

    unreachable = env.settings([t], source={"dsn": "postgresql://postgres@127.0.0.1:1/x"}).source
    assert any(
        "cannot connect" in e for e in (await SourceAdmin(unreachable.dsn).preflight(unreachable)).errors
    )


async def test_publication_is_created_and_kept_in_sync_with_config(env):
    a, b = env.create_items_table("a"), env.create_items_table("b")
    admin = SourceAdmin(env.dsn)
    await admin.ensure_publication(env.settings([a]).source)
    tables = lambda: {
        r[0] for r in env.sql("SELECT tablename FROM pg_publication_tables WHERE pubname=%s", env.pub)
    }
    assert tables() == {a}
    await admin.ensure_publication(env.settings([a, b]).source)  # config grew -> ALTER PUBLICATION
    assert tables() == {a, b}
    await admin.ensure_publication(env.settings([b]).source)  # and shrank
    assert tables() == {b}
    env.sql(f'DROP PUBLICATION "{env.pub}"')
    await admin.ensure_publication(env.settings([], source={"all_tables": True, "tables": []}).source)
    assert env.sql("SELECT puballtables FROM pg_publication WHERE pubname=%s", env.pub)[0][0] is True
    with pytest.raises(PreflightError, match="FOR ALL TABLES"):
        await admin.ensure_publication(env.settings([a]).source)


async def test_all_tables_resolution_and_drop_slot(env):
    t = env.create_items_table()
    admin = SourceAdmin(env.dsn)
    resolved = await admin.resolve_tables(env.settings([], source={"all_tables": True, "tables": []}).source)
    assert f"public.{t}" in {x.name for x in resolved}
    assert await admin.drop_slot(env.slot) is False
    env.sql("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", env.slot)
    assert (await admin.get_slot(env.slot)).plugin == "pgoutput"
    assert await admin.drop_slot(env.slot) is True


def test_cli_check_and_drop_slot(env, tmp_path):
    t = env.create_items_table()
    p = tmp_path / "c.yaml"
    p.write_text(f"""
pipeline: {env.pipeline}
source: {{dsn: "{PG_DSN}", slot: {env.slot}, publication: {env.pub}, tables: [{t}]}}
sinks: [{{name: m, type: memory}}]
logging: {{level: WARNING}}
""")
    runner = CliRunner()
    ok = runner.invoke(app, ["check", "-c", str(p)])
    assert ok.exit_code == 0 and "OK" in ok.stdout

    bad = tmp_path / "bad.yaml"
    bad.write_text(p.read_text().replace(f"tables: [{t}]", "tables: [missing_tbl]"))
    res = runner.invoke(app, ["check", "-c", str(bad)])
    assert res.exit_code == 1 and "does not exist" in res.stdout

    env.sql("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", env.slot)
    assert "dropped" in runner.invoke(app, ["drop-slot", "-c", str(p), "--yes"]).stdout


def test_run_command_serves_api_streams_events_and_shuts_down_gracefully_on_sigterm(env, tmp_path):
    """The real binary end to end: `walflow run` with the admin API on, a file sink, SIGTERM."""
    import json
    import os
    import signal
    import socket
    import subprocess
    import sys
    import time

    import httpx

    t = env.create_items_table()
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    out = tmp_path / "events.jsonl"
    cfg = tmp_path / "c.yaml"
    cfg.write_text(f"""
pipeline: {env.pipeline}
source: {{dsn: "{PG_DSN}", slot: {env.slot}, publication: {env.pub}, tables: [{t}]}}
checkpoint: {{type: file, path: "{tmp_path}/ckpt.json"}}
dlq: {{type: memory}}
sinks: [{{name: f, type: file, options: {{path: "{out}"}}}}]
engine: {{status_interval: 0.2, monitor_interval: 0.5, checkpoint_interval: 0.2}}
api: {{host: 127.0.0.1, port: {port}, token: sekret}}
logging: {{level: WARNING}}
""")
    proc = subprocess.Popen([sys.executable, "-m", "walflow", "run", "-c", str(cfg)], env={**os.environ})
    base = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                if httpx.get(f"{base}/ready", timeout=1).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            time.sleep(0.2)
        else:
            pytest.fail("engine never became ready")

        env.sql(f"INSERT INTO {t} VALUES (1, 'cli', 1)")
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and not (out.exists() and out.read_text().strip()):
            time.sleep(0.1)
        assert json.loads(out.read_text().splitlines()[0])["after"]["name"] == "cli"

        assert httpx.get(f"{base}/status").status_code == 401  # token enforced
        status = httpx.get(f"{base}/status", headers={"Authorization": "Bearer sekret"}).json()
        assert status["state"] == "running" and status["sinks"]["f"]["circuit"] == "closed"
        assert "walflow_events_delivered_total" in httpx.get(f"{base}/metrics").text

        t0 = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=20) == 0, "SIGTERM must trigger a clean, graceful exit"
        assert time.monotonic() - t0 < 15
    finally:
        if proc.poll() is None:
            proc.kill()
