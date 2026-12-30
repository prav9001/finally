"""Massive (formerly Polygon.io) API client for real market data."""

from __future__ import annotations

import asyncio
import logging

from massive import RESTClient
from massive.rest.models import TickerSnapshot

from .cache import PriceCache
from .interface import MarketDataSource
from .tickers import normalize_ticker

logger = logging.getLogger(__name__)


def to_unix_seconds(ts: int | float | None) -> float | None:
    """Convert a Massive timestamp to Unix seconds.

    One snapshot mixes units: trades and `updated` are in nanoseconds, minute bars
    in milliseconds. The magnitudes don't overlap, so it is enough to infer the unit.
    """
    if not ts:
        return None
    if ts > 1e17:
        return ts / 1e9  # nanoseconds
    if ts > 1e14:
        return ts / 1e6  # microseconds
    if ts > 1e11:
        return ts / 1e3  # milliseconds
    return float(ts)


def extract_price(snap: TickerSnapshot) -> tuple[float, float | None] | None:
    """Best available (price, unix_seconds) from a snapshot, or None.

    lastTrade is only present on plans that include trades, so fall back to the
    latest minute bar, then today's bar, then the previous day's. Zero counts as
    missing: `min` and `day` are zeroed when snapshots reset overnight.
    """
    updated = to_unix_seconds(snap.updated)
    if snap.last_trade and snap.last_trade.price:
        return snap.last_trade.price, to_unix_seconds(snap.last_trade.sip_timestamp) or updated
    if snap.min and snap.min.close:
        return snap.min.close, to_unix_seconds(snap.min.timestamp) or updated
    if snap.day and snap.day.close:
        return snap.day.close, updated
    if snap.prev_day and snap.prev_day.close:
        return snap.prev_day.close, updated
    return None


class MassiveDataSource(MarketDataSource):
    """MarketDataSource backed by the Massive REST API.

    Polls GET /v2/snapshot/locale/us/markets/stocks/tickers for all tracked
    tickers in a single API call, then writes results to the PriceCache.
    """

    def __init__(
        self,
        api_key: str,
        price_cache: PriceCache,
        poll_interval: float = 15.0,
    ) -> None:
        self._api_key = api_key
        self._cache = price_cache
        self._interval = poll_interval
        self._tickers: list[str] = []
        self._task: asyncio.Task | None = None
        self._client: RESTClient | None = None

    async def start(self, tickers: list[str]) -> None:
        # retries=0: the client otherwise retries a 429 three times straight away,
        # spending four requests of the rate limit on one poll. The loop is our retry.
        self._client = RESTClient(api_key=self._api_key, retries=0)
        self._tickers = list(dict.fromkeys(normalize_ticker(t) for t in tickers))

        # Do an immediate first poll so the cache has data right away
        await self._poll_once()

        self._task = asyncio.create_task(self._poll_loop(), name="massive-poller")
        logger.info(
            "Massive poller started: %d tickers, %.1fs interval",
            len(self._tickers),
            self._interval,
        )

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        self._client = None
        logger.info("Massive poller stopped")

    async def add_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        if ticker not in self._tickers:
            self._tickers.append(ticker)
            logger.info("Massive: added ticker %s (will appear on next poll)", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        self._tickers = [t for t in self._tickers if t != ticker]
        self._cache.remove(ticker)
        logger.info("Massive: removed ticker %s", ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- Internal ---

    async def _poll_loop(self) -> None:
        """Poll on interval. First poll already happened in start()."""
        while True:
            await asyncio.sleep(self._interval)
            await self._poll_once()

    async def _poll_once(self) -> None:
        """Execute one poll cycle. Never raises: the loop retries next interval."""
        if not self._tickers or not self._client:
            return

        requested = list(self._tickers)
        try:
            # RESTClient is synchronous: run it in a thread so the event loop stays free
            snapshots = await asyncio.to_thread(self._fetch_snapshots, requested)
        except Exception as e:
            # Bad key, plan without snapshots, rate limit, network error. The message
            # carries the API's own explanation. The cache keeps its last prices.
            logger.error("Massive poll failed: %s", e)
            return

        updated: set[str] = set()
        for snap in snapshots:
            # Skip tickers removed while the request was in flight; writing them
            # would bring them back into the cache for good.
            if snap.ticker not in self._tickers:
                continue
            try:
                extracted = extract_price(snap)
                if extracted is None:
                    continue
                price, timestamp = extracted
                previous_close = snap.prev_day.close if snap.prev_day else None
                self._cache.update(
                    ticker=snap.ticker,
                    price=price,
                    timestamp=timestamp,
                    session_open=previous_close or None,
                )
                updated.add(snap.ticker)
            except (AttributeError, TypeError) as e:
                logger.warning("Skipping snapshot for %s: %s", snap.ticker, e)

        missing = set(requested) - updated
        if missing:
            logger.warning("Massive returned no price for: %s", ", ".join(sorted(missing)))

    def _fetch_snapshots(self, tickers: list[str]) -> list[TickerSnapshot]:
        """Synchronous call to the Massive REST API. Runs in a thread."""
        # Pass the string "stocks", not SnapshotMarketType.STOCKS: the client formats
        # the enum member into the URL as "SnapshotMarketType.STOCKS" (massive 2.2.0).
        return self._client.get_snapshot_all(market_type="stocks", tickers=tickers)
