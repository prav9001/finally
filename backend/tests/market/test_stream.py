"""Tests for the SSE stream generator and router factory."""

import json

from fastapi import FastAPI

from app.market.cache import PriceCache
from app.market.stream import _generate_events, create_stream_router


class FakeRequest:
    """Minimal stand-in for a Starlette Request."""

    def __init__(self, disconnect_after: int = 1000) -> None:
        self.client = None
        self._calls = 0
        self._disconnect_after = disconnect_after

    async def is_disconnected(self) -> bool:
        self._calls += 1
        return self._calls > self._disconnect_after


async def collect(gen, n: int) -> list[str]:
    out = []
    async for chunk in gen:
        out.append(chunk)
        if len(out) >= n:
            break
    await gen.aclose()
    return out


class TestGenerateEvents:
    async def test_retry_then_price_event(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        chunks = await collect(_generate_events(cache, FakeRequest(), interval=0.01), 2)
        assert chunks[0] == "retry: 1000\n\n"
        assert chunks[1].startswith("data: ")
        payload = json.loads(chunks[1][len("data: "):])
        assert payload["AAPL"]["session_open"] == 190.00
        assert payload["AAPL"]["session_change_percent"] == 0.0

    async def test_heartbeat_when_prices_unchanged(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        gen = _generate_events(cache, FakeRequest(), interval=0.01, heartbeat_interval=0.05)
        chunks = await collect(gen, 3)
        assert chunks[1].startswith("data: ")
        assert chunks[2] == "event: heartbeat\ndata: {}\n\n"

    async def test_heartbeat_with_empty_cache(self):
        cache = PriceCache()
        gen = _generate_events(cache, FakeRequest(), interval=0.01, heartbeat_interval=0.05)
        chunks = await collect(gen, 2)
        assert chunks[1] == "event: heartbeat\ndata: {}\n\n"

    async def test_stops_on_disconnect(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        gen = _generate_events(cache, FakeRequest(disconnect_after=0), interval=0.01)
        chunks = [c async for c in gen]
        assert chunks == ["retry: 1000\n\n"]


class TestCreateStreamRouter:
    def test_each_call_returns_fresh_router(self):
        cache = PriceCache()
        r1 = create_stream_router(cache)
        r2 = create_stream_router(cache)
        assert r1 is not r2
        assert len(r1.routes) == 1
        assert len(r2.routes) == 1

    def test_route_path(self):
        app = FastAPI()
        app.include_router(create_stream_router(PriceCache()))
        paths = [r.path for r in app.routes]
        assert paths.count("/api/stream/prices") == 1
