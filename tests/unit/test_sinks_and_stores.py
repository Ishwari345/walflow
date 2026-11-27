import json
import time

import httpx
import pytest

from walflow.checkpoint.stores import FileCheckpointStore, MemoryCheckpointStore
from walflow.core.errors import PermanentSinkError, RetryableSinkError
from walflow.core.events import Event
from walflow.core.interfaces import CheckpointState
from walflow.dlq.stores import MemoryDeadLetterStore
from walflow.sinks.file import FileSink
from walflow.sinks.webhook import WebhookSink, sign, verify_signature


def ev(i=1):
    return Event("c", "public", "t", {"id": i}, None, {"id": i}, 100 + i, 0)


def webhook(handler, **kw):
    return WebhookSink("w", "http://hook.test/x", transport=httpx.MockTransport(handler), **kw)


async def test_webhook_signs_and_identifies_events():
    seen = {}

    def handler(req: httpx.Request):
        seen["h"], seen["body"] = req.headers, req.content
        return httpx.Response(204)

    s = webhook(handler, secret="topsecret")
    await s.send_batch([ev(7)])
    h = seen["h"]
    assert h["x-walflow-event-id"] == ev(7).id
    assert verify_signature("topsecret", h["x-walflow-timestamp"], seen["body"], h["x-walflow-signature"])
    assert not verify_signature("wrong", h["x-walflow-timestamp"], seen["body"], h["x-walflow-signature"])
    assert json.loads(seen["body"])["key"] == {"id": 7}


def test_signature_rejects_tampering_and_replays():
    ts = str(int(time.time()))
    sig = sign("k", ts, b"body")
    assert verify_signature("k", ts, b"body", sig)
    assert not verify_signature("k", ts, b"b0dy", sig)
    old = str(int(time.time()) - 3600)
    assert not verify_signature("k", old, b"body", sign("k", old, b"body")), "stale timestamps are rejected"
    assert not verify_signature("k", "garbage", b"body", sig)


@pytest.mark.parametrize("status", [500, 502, 503, 429, 408])
async def test_webhook_retryable_statuses(status):
    with pytest.raises(RetryableSinkError):
        await webhook(lambda r: httpx.Response(status)).send_batch([ev()])


async def test_webhook_honours_retry_after():
    with pytest.raises(RetryableSinkError) as exc:
        await webhook(lambda r: httpx.Response(429, headers={"Retry-After": "7"})).send_batch([ev()])
    assert exc.value.retry_after == 7.0


@pytest.mark.parametrize("status", [400, 401, 404, 422])
async def test_webhook_client_errors_are_permanent(status):
    with pytest.raises(PermanentSinkError):
        await webhook(lambda r: httpx.Response(status)).send_batch([ev()])


async def test_webhook_network_errors_are_retryable():
    def boom(req):
        raise httpx.ConnectError("refused")

    with pytest.raises(RetryableSinkError):
        await webhook(boom).send_batch([ev()])


async def test_file_sink_writes_jsonl_and_rotates(tmp_path):
    path = tmp_path / "out" / "events.jsonl"
    s = FileSink("f", str(path), fsync=False, rotate_mb=0.0003)  # ~300 bytes
    await s.start()
    for i in range(6):
        await s.send_batch([ev(i)])
    await s.close()
    files = sorted(p.name for p in path.parent.iterdir())
    assert len(files) > 1, files
    lines = [json.loads(line) for p in path.parent.iterdir() for line in p.read_text().splitlines()]
    assert sorted(line["key"]["id"] for line in lines) == list(range(6)), "rotation must not lose events"


async def test_file_checkpoint_roundtrip_and_atomicity(tmp_path):
    store = FileCheckpointStore(str(tmp_path / "d" / "ckpt.json"))
    assert (await store.load()).phase == "new"
    await store.save(CheckpointState("streaming", 123, "s", {"public.t": {"version": 2}}))
    again = await store.load()
    assert (again.phase, again.confirmed_lsn, again.slot, again.schemas["public.t"]["version"]) == (
        "streaming",
        123,
        "s",
        2,
    )
    assert [p.name for p in (tmp_path / "d").iterdir()] == ["ckpt.json"], "no temp files left behind"


async def test_memory_checkpoint_and_dlq():
    m = MemoryCheckpointStore()
    await m.save(CheckpointState("streaming", 5))
    assert (await m.load()).confirmed_lsn == 5
    d = MemoryDeadLetterStore()
    await d.add("s", ev(), "err", 3)
    (item,) = await d.list_items()
    assert item.attempts == 3 and await d.count() == 1
    assert await d.remove([item.entry_id, "nope"]) == 1 and await d.count() == 0
