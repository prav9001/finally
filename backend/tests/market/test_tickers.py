"""Ticker validation, reconciliation, and removal reaching SSE clients."""

import json

import pytest

from app.market import PriceCache, reconcile_tickers, validate_ticker
from app.market.factory import create_market_data_source
from app.market.simulator import SimulatorDataSource
from app.market.stream import _generate_events


class FakeRequest:
    client = None

    async def is_disconnected(self) -> bool:
        return False


@pytest.mark.parametrize("raw,expected", [(" aapl ", "AAPL"), ("V", "V"), ("brk.b", "BRK.B")])
def test_valid(raw, expected):
    assert validate_ticker(raw) == expected


@pytest.mark.parametrize("raw", ["", "TOOLONG", "AA PL", "123", "A;DROP", "AAPL\nX"])
def test_invalid(raw):
    with pytest.raises(ValueError):
        validate_ticker(raw)


async def test_reconcile_adds_and_removes():
    cache = PriceCache()
    source = SimulatorDataSource(cache, update_interval=60)
    await source.start(["AAPL", "TSLA"])
    await reconcile_tickers(source, ["aapl", "PYPL"])
    assert set(source.get_tickers()) == {"AAPL", "PYPL"}
    assert "TSLA" not in cache and "PYPL" in cache
    await source.stop()


async def test_removing_last_ticker_sends_empty_map():
    cache = PriceCache()
    cache.update("AAPL", 190)
    gen = _generate_events(cache, FakeRequest(), interval=0.01)
    await anext(gen)  # retry directive
    assert "AAPL" in json.loads((await anext(gen))[6:])
    cache.remove("AAPL")
    assert await anext(gen) == "data: {}\n\n"
    await gen.aclose()


@pytest.mark.parametrize("raw,expected", [("", 15), ("5", 5), ("0", 15), ("x", 15), ("nan", 15)])
def test_poll_interval(monkeypatch, raw, expected):
    monkeypatch.setenv("MASSIVE_API_KEY", "key")
    monkeypatch.setenv("MASSIVE_POLL_INTERVAL", raw)
    assert create_market_data_source(PriceCache())._interval == expected
