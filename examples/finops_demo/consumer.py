"""Reads walflow's Redis stream for cloud_costs, de-duplicates by event id and flags anomalies."""

import json
import os
import socket

import redis
from detector import AnomalyDetector

STREAM = "walflow.public.cloud_costs"
GROUP, CONSUMER = "finops", socket.gethostname()

r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
try:
    r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
except redis.ResponseError:
    pass  # group already exists

detector = AnomalyDetector()
print(f"consuming {STREAM} as {GROUP}/{CONSUMER}", flush=True)
while True:
    for _stream, entries in r.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=100, block=2000) or []:
        for entry_id, fields in entries:
            event = json.loads(fields[b"data"])
            if event["op"] in ("c", "r") and not detector.seen_before(event["id"]):
                row = event["after"]
                anomaly = detector.observe(row["service"], float(row["cost_usd"]))
                if anomaly:
                    print(
                        f"ANOMALY {anomaly.service}: ${anomaly.cost:.2f} vs mean ${anomaly.mean:.2f} (z={anomaly.z:.1f})  "
                        f"[event {event['id']}]",
                        flush=True,
                    )
            r.xack(STREAM, GROUP, entry_id)
