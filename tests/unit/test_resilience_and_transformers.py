import asyncio

import pytest

from walflow.config import TransformerSettings
from walflow.core.errors import ConfigError
from walflow.core.events import Event
from walflow.pipeline.resilience import CircuitBreaker, RetryPolicy
from walflow.pipeline.transformers import DropColumns, MaskColumns, TableFilter, build_transformers


def ev(table="users", after=None, key=None):
    return Event(
        "c", "public", table, key or {"id": 1}, None, after or {"id": 1, "email": "a@b.c", "pw": "x"}, 1, 0
    )


# ---- retry policy ---------------------------------------------------------------------
def test_backoff_grows_exponentially_and_is_capped():
    p = RetryPolicy(base_delay=1, max_delay=10)
    top = lambda n: p.delay(n, rng=lambda: 1.0)
    assert [top(n) for n in (1, 2, 3, 4, 5, 9)] == [1, 2, 4, 8, 10, 10]


def test_jitter_stays_within_half_to_full_window():
    p = RetryPolicy(base_delay=4, max_delay=100)
    assert p.delay(1, rng=lambda: 0.0) == 2.0 and p.delay(1, rng=lambda: 1.0) == 4.0


# ---- circuit breaker ----------------------------------------------------------------------
async def test_breaker_state_machine():
    now = [0.0]
    b = CircuitBreaker(threshold=2, reset_timeout=10, clock=lambda: now[0])
    await b.wait_until_allowed()
    b.record_failure()
    assert b.state == "closed"
    b.record_failure()
    assert b.state == "open"
    waiter = asyncio.create_task(b.wait_until_allowed())
    await asyncio.sleep(0.05)
    assert not waiter.done(), "callers wait while the circuit is open"
    now[0] = 11.0  # reset timeout elapses
    await asyncio.wait_for(waiter, 1)
    assert b.state == "half_open"
    second = asyncio.create_task(b.wait_until_allowed())
    await asyncio.sleep(0.1)
    assert not second.done(), "only ONE probe is allowed through in half-open"
    b.record_failure()  # probe fails -> back to open
    assert b.state == "open"
    second.cancel()
    now[0] = 30.0
    await b.wait_until_allowed()
    b.record_success()
    assert b.state == "closed" and b.metric_value == 0


# ---- transformers -----------------------------------------------------------------------------
def test_table_filter_include_exclude():
    f = TableFilter({"include": ["public.*"], "exclude": ["public.audit_*"]})
    assert f.apply(ev("users")) is not None
    assert f.apply(ev("audit_log")) is None
    assert TableFilter({"include": ["other.*"]}).apply(ev("users")) is None


def test_drop_columns():
    out = DropColumns({"columns": {"public.users": ["pw"]}}).apply(ev())
    assert "pw" not in out.after and "email" in out.after


@pytest.mark.parametrize("mode,expected", [("redact", "***"), ("null", None)])
def test_mask_modes(mode, expected):
    out = MaskColumns({"columns": {"public.users": ["email"]}, "mode": mode}).apply(ev())
    assert out.after["email"] == expected and out.after["pw"] == "x"


def test_mask_hash_is_deterministic_salted_and_hides_value():
    a = MaskColumns({"columns": {"*": ["email"]}, "salt": "s1"}).apply(ev()).after["email"]
    b = MaskColumns({"columns": {"*": ["email"]}, "salt": "s1"}).apply(ev()).after["email"]
    c = MaskColumns({"columns": {"*": ["email"]}, "salt": "s2"}).apply(ev()).after["email"]
    assert a == b != c and "a@b.c" not in a and len(a) == 16


def test_mask_never_touches_key_columns_or_other_tables_and_masks_before_image():
    m = MaskColumns({"columns": {"public.users": ["id", "email"]}, "mode": "redact"})
    e = ev()
    e.before = {"id": 1, "email": "old@b.c"}
    out = m.apply(e)
    assert out.after["id"] == 1 and out.before["email"] == "***"
    other = m.apply(ev("orders", {"id": 1, "email": "z"}))
    assert other.after["email"] == "z"


def test_unknown_transformer_and_bad_mode_are_config_errors():
    with pytest.raises(ConfigError):
        build_transformers([TransformerSettings(type="nope")])
    with pytest.raises(ConfigError):
        MaskColumns({"mode": "bogus"})
