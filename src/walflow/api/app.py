"""Admin / operations API (FastAPI).

It is deliberately *not* on the data path: it only observes and controls the engine.

  GET  /health       liveness  (process is up)
  GET  /ready        readiness (replication stream connected)
  GET  /metrics      Prometheus
  GET  /status       lag, LSNs, queue depths, circuit breakers      [auth]
  GET  /schemas      known table schemas + versions                  [auth]
  POST /pause        stop consuming (Postgres retains WAL)           [auth]
  POST /resume                                                       [auth]
  GET  /dlq          dead-lettered events                            [auth]
  POST /dlq/replay   re-deliver (all, or {"ids": [...]})             [auth]
  POST /dlq/purge    delete ({"ids": [...]} or {"all": true})        [auth]

If ``api.token`` is configured, [auth] endpoints require ``Authorization: Bearer <token>``.
"""

from __future__ import annotations

import hmac
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, Field

from walflow import __version__
from walflow.config import Settings
from walflow.pipeline.engine import Engine


class ReplayRequest(BaseModel):
    ids: list[str] | None = None
    limit: int = Field(default=1000, ge=1, le=100_000)


class PurgeRequest(BaseModel):
    ids: list[str] | None = None
    all: bool = False


def create_app(engine: Engine, settings: Settings) -> FastAPI:
    app = FastAPI(title="walflow admin", version=__version__, docs_url="/docs", redoc_url=None)
    token = settings.api.token

    async def require_auth(authorization: str | None = Header(default=None)) -> None:
        if not token:
            return
        supplied = (authorization or "").removeprefix("Bearer ").strip()
        if not hmac.compare_digest(supplied.encode(), token.encode()):
            raise HTTPException(status_code=401, detail="invalid or missing bearer token")

    auth = [Depends(require_auth)]

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    @app.get("/ready")
    async def ready(response: Response) -> dict[str, Any]:
        st = engine.status()
        ok = engine.ready.is_set() and st["connected"] and st["state"] != "stopping"
        if not ok:
            response.status_code = 503
        return {"ready": ok, "state": st["state"], "connected": st["connected"]}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(engine.metrics.render(), media_type="text/plain; version=0.0.4")

    @app.get("/status", dependencies=auth)
    async def status() -> dict[str, Any]:
        return engine.status()

    @app.get("/schemas", dependencies=auth)
    async def schemas() -> dict[str, Any]:
        return engine.schemas()

    @app.post("/pause", dependencies=auth)
    async def pause() -> dict[str, Any]:
        engine.pause()
        return {"paused": True}

    @app.post("/resume", dependencies=auth)
    async def resume() -> dict[str, Any]:
        engine.resume()
        return {"paused": False}

    @app.get("/dlq", dependencies=auth)
    async def dlq_list(limit: int = 100) -> dict[str, Any]:
        items = await engine.dlq.list_items(min(max(limit, 1), 1000))
        return {
            "total": await engine.dlq.count(),
            "items": [
                {
                    "entry_id": d.entry_id, "sink": d.sink, "error": d.error, "attempts": d.attempts,
                    "failed_at": d.failed_at, "event": d.event.to_dict(),
                }
                for d in items
            ],
        }  # fmt: skip

    @app.post("/dlq/replay", dependencies=auth)
    async def dlq_replay(body: ReplayRequest | None = None) -> dict[str, int]:
        body = body or ReplayRequest()
        return await engine.replay_dlq(body.ids, body.limit)

    @app.post("/dlq/purge", dependencies=auth)
    async def dlq_purge(body: PurgeRequest) -> dict[str, int]:
        if body.all:
            ids = [d.entry_id for d in await engine.dlq.list_items(100_000)]
        elif body.ids:
            ids = body.ids
        else:
            raise HTTPException(status_code=400, detail='provide "ids" or {"all": true}')
        return {"removed": await engine.dlq.remove(ids)}

    return app
