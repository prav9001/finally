"""MassiveDataSource against a local HTTP server, through the real RESTClient."""

import json
import threading
from functools import partial
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from massive import RESTClient

from app.market.cache import PriceCache
from app.market.massive_client import MassiveDataSource

AAPL = {
    "ticker": "AAPL",
    "updated": 1605192894630916600,
    "day": {"o": 119.62, "h": 120.53, "l": 118.81, "c": 120.42, "v": 28727868},
    "lastTrade": {"p": 120.47, "s": 236, "t": 1605192894630916600, "x": 10},
    "min": {"c": 120.4, "t": 1605192840000},
    "prevDay": {"c": 119.49},
}


@pytest.fixture
def api(monkeypatch):
    """Fake Massive API. Set api.status / api.tickers; read api.paths."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            server.paths.append(self.path)
            body = json.dumps({"status": "OK", "tickers": server.tickers}).encode()
            self.send_response(server.status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.status, server.tickers, server.paths = 200, [AAPL], []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr("app.market.massive_client.RESTClient", partial(RESTClient, base=base))
    yield server
    server.shutdown()
    server.server_close()


async def poll(tickers: list[str]) -> PriceCache:
    cache = PriceCache()
    source = MassiveDataSource("key", cache, poll_interval=60)
    await source.start(tickers)
    await source.stop()
    return cache


async def test_url_price_timestamp_and_baseline(api):
    update = (await poll(["aapl"])).get("AAPL")
    assert api.paths[0].startswith("/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL")
    assert update.price == 120.47
    assert update.timestamp == pytest.approx(1605192894.63, abs=0.01)
    assert update.session_open == 119.49
    assert update.session_change_percent == pytest.approx(0.8202, abs=0.001)


async def test_plan_without_trades_uses_minute_bar(api):
    api.tickers = [{k: v for k, v in AAPL.items() if k != "lastTrade"}]
    update = (await poll(["AAPL"])).get("AAPL")
    assert (update.price, update.timestamp) == (120.4, 1605192840.0)


async def test_overnight_reset_uses_previous_close(api):
    api.tickers = [{"ticker": "AAPL", "day": {"c": 0}, "min": {"c": 0}, "prevDay": {"c": 119.49}}]
    assert (await poll(["AAPL"])).get_price("AAPL") == 119.49


async def test_unknown_ticker_has_no_price(api):
    cache = await poll(["AAPL", "ZZZZ"])
    assert cache.get("ZZZZ") is None


async def test_rate_limited_poll_costs_one_request(api):
    api.status = 429
    assert len(await poll(["AAPL"])) == 0
    assert len(api.paths) == 1


async def test_ticker_removed_during_request_stays_removed(api, monkeypatch):
    cache = PriceCache()
    source = MassiveDataSource("key", cache, poll_interval=60)
    await source.start(["AAPL"])
    fetch = source._fetch_snapshots

    def fetch_then_remove(tickers):
        result = fetch(tickers)
        source._tickers = []  # What remove_ticker() does while the request is out
        cache.remove("AAPL")
        return result

    monkeypatch.setattr(source, "_fetch_snapshots", fetch_then_remove)
    await source._poll_once()
    assert "AAPL" not in cache
    await source.stop()
