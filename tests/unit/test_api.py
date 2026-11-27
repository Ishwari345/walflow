from fastapi.testclient import TestClient

from walflow.api.app import create_app
from walflow.checkpoint.stores import MemoryCheckpointStore
from walflow.config import RetrySettings, Settings
from walflow.core.events import Event
from walflow.dlq.stores import MemoryDeadLetterStore
from walflow.observability.metrics import Metrics
from walflow.pipeline.dispatcher import SinkPipeline
from walflow.pipeline.engine import Engine
from walflow.sinks.memory import MemorySink


def build(token=None):
    settings = Settings.load(
        None, source={"dsn": "postgresql://x/y", "tables": ["t"]},
        sinks=[{"name": "m", "type": "memory"}], api={"token": token},
    )  # fmt: skip
    dlq = MemoryDeadLetterStore()
    engine = Engine(settings, checkpoint=MemoryCheckpointStore(), dlq=dlq, metrics=Metrics())
    sink = MemorySink("m")
    engine.pipelines.append(
        SinkPipeline(name="m", sink=sink, tables=["*"], partitions=1, queue_size=10, retry=RetrySettings(),
                     tracker=engine.tracker, dlq=dlq, metrics=engine.metrics)
    )  # fmt: skip
    return engine, dlq, sink, TestClient(create_app(engine, settings))


def test_health_ready_metrics_status():
    engine, _, _, c = build()
    assert c.get("/health").json()["status"] == "ok"
    assert c.get("/ready").status_code == 503  # engine not streaming
    assert "walflow_events_delivered_total" in c.get("/metrics").text
    st = c.get("/status").json()
    assert st["sinks"]["m"]["circuit"] == "closed" and st["confirmed_lsn"] == "0/0"


def test_pause_resume():
    engine, _, _, c = build()
    assert c.post("/pause").json() == {"paused": True} and engine.paused
    assert c.get("/status").json()["state"] == "paused"
    assert c.post("/resume").json() == {"paused": False} and not engine.paused


def test_dlq_list_replay_purge():
    engine, dlq, sink, c = build()
    import asyncio

    e = Event("c", "public", "t", {"id": 1}, None, {"id": 1}, 5, 0)
    asyncio.run(dlq.add("m", e, "boom", 2))
    body = c.get("/dlq").json()
    assert (
        body["total"] == 1
        and body["items"][0]["error"] == "boom"
        and body["items"][0]["event"]["key"] == {"id": 1}
    )
    assert c.post("/dlq/replay").json() == {"replayed": 1, "failed": 0}
    assert len(sink.events) == 1 and c.get("/dlq").json()["total"] == 0
    asyncio.run(dlq.add("m", e, "boom", 2))
    assert c.post("/dlq/purge", json={}).status_code == 400
    assert c.post("/dlq/purge", json={"all": True}).json() == {"removed": 1}


def test_bearer_token_protects_operational_endpoints_but_not_probes():
    _, _, _, c = build(token="s3cret")
    assert c.get("/health").status_code == 200 and c.get("/metrics").status_code == 200
    assert c.get("/status").status_code == 401
    assert c.post("/pause").status_code == 401
    assert c.get("/status", headers={"Authorization": "Bearer nope"}).status_code == 401
    assert c.get("/status", headers={"Authorization": "Bearer s3cret"}).status_code == 200
