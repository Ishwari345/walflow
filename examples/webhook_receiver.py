"""Reference webhook receiver: verifies the HMAC signature and is idempotent.

    SECRET=topsecret uvicorn examples.webhook_receiver:app --port 9000

Point a walflow `webhook` sink at http://localhost:9000/hook (options.secret: topsecret).
"""

import os

from fastapi import FastAPI, HTTPException, Request

from walflow.sinks.webhook import verify_signature

SECRET = os.environ.get("SECRET", "topsecret")
app = FastAPI()
processed: set[str] = set()  # use a database unique constraint / Redis SETNX in production


@app.post("/hook")
async def hook(request: Request) -> dict[str, str]:
    body = await request.body()
    h = request.headers
    if not verify_signature(SECRET, h.get("x-walflow-timestamp", ""), body, h.get("x-walflow-signature", "")):
        raise HTTPException(status_code=401, detail="bad signature")
    event_id = h["x-walflow-event-id"]
    if (
        event_id in processed
    ):  # at-least-once delivery => duplicates are normal; ack them without re-processing
        return {"status": "duplicate"}
    processed.add(event_id)
    # ... apply the change to your system here ...
    return {"status": "ok"}
