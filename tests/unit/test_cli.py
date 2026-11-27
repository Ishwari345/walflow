from typer.testing import CliRunner

from walflow.cli import app

runner = CliRunner()


def cfg(tmp_path, body):
    p = tmp_path / "c.yaml"
    p.write_text(body)
    return str(p)


GOOD = """
source: {dsn: "postgresql://user:hunter2@localhost/db", tables: [orders]}
sinks:
  - {name: w, type: webhook, options: {url: "http://x", secret: "shh"}}
api: {token: "tok"}
"""


def test_version():
    assert runner.invoke(app, ["version"]).stdout.strip() == "1.0.0"


def test_show_config_redacts_secrets(tmp_path):
    out = runner.invoke(app, ["show-config", "-c", cfg(tmp_path, GOOD)])
    assert out.exit_code == 0
    assert (
        "hunter2" not in out.stdout
        and "shh" not in out.stdout
        and "tok" not in out.stdout.replace("token", "")
    )
    assert "postgresql://user:***@localhost/db" in out.stdout


def test_invalid_config_exits_2_with_message(tmp_path):
    out = runner.invoke(app, ["check", "-c", cfg(tmp_path, "source: {dsn: x}\nsinks: []")])
    assert out.exit_code == 2 and "configuration error" in (
        out.output + out.stderr if out.stderr_bytes else out.output
    )


def test_missing_config_file():
    assert runner.invoke(app, ["run", "-c", "/nonexistent.yaml"]).exit_code == 2
