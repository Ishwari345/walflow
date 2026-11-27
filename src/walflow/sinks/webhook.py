"""HTTP webhook sink with HMAC-signed requests.

Each event is POSTed as JSON. Headers let the receiver authenticate and de-duplicate:

    X-Walflow-Event-Id:   0/16B3A58:3        (stable across redeliveries: use as idempotency key)
    X-Walflow-Timestamp:  1767000000
    X-Walflow-Signature:  sha256=<hex>       HMAC-SHA256(secret, f"{timestamp}.{body}")

Status handling: 2xx = delivered; 408/425/429/5xx and network errors = retry (honouring
Retry-After); any other status = the receiver rejected the event => permanent => DLQ.
"""

from __future__ import annotations

import hashlib
import hmac
import time
from typing import Any

import httpx

from walflow.core.errors import ConfigError, PermanentSinkError, RetryableSinkError
from walflow.core.events import Event
from walflow.core.interfaces import Sink
from walflow.sinks.registry import register_sink

_RETRYABLE_STATUS = {408, 425, 429}


def sign(secret: str, timestamp: str, body: bytes) -> str:
    mac = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256)
    return "sha256=" + mac.hexdigest()


def verify_signature(
    secret: str,
    timestamp: str,
    body: bytes,
    signature: str,
    *,
    tolerance: float = 300,
    now: float | None = None,
) -> bool:
    """Receiver-side helper: constant-time signature check + replay-window check."""
    try:
        age = abs((now if now is not None else time.time()) - float(timestamp))
    except ValueError:
        return False
    if age > tolerance:
        return False
    return hmac.compare_digest(sign(secret, timestamp, body), signature)


class WebhookSink(Sink):
    max_batch_size = 1  # one HTTP request per event keeps the receiver contract simple

    def __init__(
        self,
        name: str,
        url: str,
        *,
        secret: str | None = None,
        timeout: float = 10.0,
        headers: dict[str, str] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__(name)
        self.url = url
        self.secret = secret
        self._headers = headers or {}
        self._client = httpx.AsyncClient(timeout=timeout, transport=transport)

    async def send_batch(self, events: list[Event]) -> None:
        for event in events:
            await self._send_one(event)

    async def _send_one(self, event: Event) -> None:
        body = event.to_json()
        ts = str(int(time.time()))
        headers = {
            "Content-Type": "application/json",
            "X-Walflow-Event-Id": event.id,
            "X-Walflow-Timestamp": ts,
            **self._headers,
        }
        if self.secret:
            headers["X-Walflow-Signature"] = sign(self.secret, ts, body)
        try:
            resp = await self._client.post(self.url, content=body, headers=headers)
        except httpx.HTTPError as exc:
            raise RetryableSinkError(f"{type(exc).__name__}: {exc}") from exc

        code = resp.status_code
        if 200 <= code < 300:
            return
        detail = f"HTTP {code} from {self.url}"
        if code >= 500 or code in _RETRYABLE_STATUS:
            retry_after = None
            raw = resp.headers.get("Retry-After")
            if raw:
                try:
                    retry_after = min(float(raw), 300.0)
                except ValueError:
                    retry_after = None
            raise RetryableSinkError(detail, retry_after=retry_after)
        raise PermanentSinkError(detail)

    async def close(self) -> None:
        await self._client.aclose()


@register_sink("webhook")
def _webhook(name: str, options: dict[str, Any]) -> Sink:
    if "url" not in options:
        raise ConfigError(f"sink {name!r}: option 'url' is required")
    return WebhookSink(
        name,
        str(options["url"]),
        secret=options.get("secret"),
        timeout=float(options.get("timeout", 10.0)),
        headers=dict(options.get("headers", {})),
    )
