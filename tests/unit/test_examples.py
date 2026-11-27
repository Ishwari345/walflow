import json
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from walflow.config import Settings
from walflow.sinks.webhook import sign

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "examples" / "finops_demo"))


@pytest.mark.parametrize("path", ["config/walflow.example.yaml", "deploy/walflow.docker.yaml"])
def test_shipped_configs_are_valid(path, monkeypatch):
    monkeypatch.setenv("WALFLOW_PG_DSN", "postgresql://u:p@h/db")
    s = Settings.load(ROOT / path)
    assert s.sinks and s.source.tables


def test_shipped_json_and_yaml_artifacts_parse():
    import yaml

    json.loads((ROOT / "deploy/grafana/dashboards/walflow.json").read_text())
    for f in ["deploy/compose.yml", "deploy/prometheus/alerts.yml", "deploy/prometheus/prometheus.yml"]:
        yaml.safe_load((ROOT / f).read_text())


def test_finops_detector_flags_spikes_not_noise_and_dedupes():
    from detector import AnomalyDetector

    d = AnomalyDetector()
    for i in range(40):
        assert d.observe("ec2", 12 + (i % 3) * 0.1) is None  # normal variation
    hit = d.observe("ec2", 96.0)
    assert hit is not None and hit.z > 3 and hit.service == "ec2"
    assert d.observe("s3", 500.0) is None, "not enough history for s3 yet"
    assert d.seen_before("0/1:0") is False and d.seen_before("0/1:0") is True


def test_webhook_receiver_example_verifies_signature_and_is_idempotent(monkeypatch):
    import time

    monkeypatch.setenv("SECRET", "k")
    sys.path.insert(0, str(ROOT / "examples"))
    import importlib

    import webhook_receiver

    importlib.reload(webhook_receiver)
    c = TestClient(webhook_receiver.app)
    body, ts = b'{"x":1}', str(int(time.time()))
    good = {
        "x-walflow-timestamp": ts,
        "x-walflow-signature": sign("k", ts, body),
        "x-walflow-event-id": "0/1:0",
    }
    assert c.post("/hook", content=body, headers=good).json() == {"status": "ok"}
    assert c.post("/hook", content=body, headers=good).json() == {"status": "duplicate"}
    assert (
        c.post("/hook", content=body, headers={**good, "x-walflow-signature": "sha256=bad"}).status_code
        == 401
    )
