import pytest

from walflow.config import Settings
from walflow.core.errors import ConfigError

BASE = """
pipeline: demo
source:
  dsn: ${PG_DSN}
  tables: [orders, public.users]
sinks:
  - {name: f, type: file, options: {path: /tmp/x.jsonl}}
"""


def write(tmp_path, text):
    p = tmp_path / "c.yaml"
    p.write_text(text)
    return p


def test_loads_expands_env_and_normalises_tables(tmp_path, monkeypatch):
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@h/db")
    s = Settings.load(write(tmp_path, BASE))
    assert s.source.dsn == "postgresql://u:p@h/db"
    assert [t.name for t in s.source.tables] == ["public.orders", "public.users"]
    assert s.engine.partitions == 8 and s.sinks[0].retry.failure_policy == "dlq"


def test_env_default_syntax(tmp_path, monkeypatch):
    monkeypatch.delenv("PG_DSN", raising=False)
    s = Settings.load(write(tmp_path, BASE.replace("${PG_DSN}", "${PG_DSN:-postgresql://fallback/db}")))
    assert s.source.dsn == "postgresql://fallback/db"


def test_missing_env_var_is_a_clear_error(tmp_path, monkeypatch):
    monkeypatch.delenv("PG_DSN", raising=False)
    with pytest.raises(ConfigError, match="PG_DSN"):
        Settings.load(write(tmp_path, BASE))


def test_environment_overrides_yaml(tmp_path, monkeypatch):
    monkeypatch.setenv("PG_DSN", "postgresql://x/y")
    monkeypatch.setenv("WALFLOW_ENGINE__PARTITIONS", "16")
    assert Settings.load(write(tmp_path, BASE)).engine.partitions == 16


@pytest.mark.parametrize(
    "mutation,needle",
    [
        ("source:\n  dsn: x\nsinks: [{name: a, type: file}]", "tables"),
        (BASE.replace("tables: [orders, public.users]", "tables: [orders]\n  bogus: 1"), "bogus"),
        (BASE + "  - {name: f, type: file}", "unique"),
        (BASE.replace("sinks:", "sinks: []\nx:"), ""),
    ],
)
def test_invalid_configs_raise_config_error(tmp_path, monkeypatch, mutation, needle):
    monkeypatch.setenv("PG_DSN", "postgresql://x/y")
    with pytest.raises(ConfigError) as exc:
        Settings.load(write(tmp_path, mutation))
    assert needle in str(exc.value)


def test_missing_file(tmp_path):
    with pytest.raises(ConfigError, match="not found"):
        Settings.load(tmp_path / "nope.yaml")
