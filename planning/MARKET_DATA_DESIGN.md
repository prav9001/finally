# Market Data Backend: Detailed Design

How to implement all market data functionality in `backend/app/market/`: the unified interface, the price cache, the simulator, the Massive API client and the SSE stream, plus how the rest of the backend plugs into them.

It replaces `planning/archive/MARKET_DATA_DESIGN.md` as the reference design. The archived version contains the Massive bugs listed below.

## 1. Status: what exists and what must change

Most of this design is already implemented. The simulator path works today. **The Massive path does not: with a real API key, no price ever reaches the cache.** The existing tests miss this because they use mocks that accept any field name.

Items 1–3 were reproduced by running the current code against a local HTTP server, through the real `massive` 2.2.0 client. Items 4–7 come from reading the code.

| # | Problem in the current code | Effect | Fix |
|---|---|---|---|
| 1 | `market_type=SnapshotMarketType.STOCKS` is formatted into the URL as `/locale/global/markets/SnapshotMarketType.STOCKS/` | Every request goes to a wrong URL | Pass the string `"stocks"` (§7) |
| 2 | Reads `last_trade.timestamp`, which does not exist. The field is `sip_timestamp`, in nanoseconds | Every ticker is skipped with a warning | `extract_price()` and `to_unix_seconds()` (§7) |
| 3 | The client's default of 3 immediate retries applies to HTTP 429 | One rate-limited poll makes 4 requests | `retries=0` (§7) |
| 4 | No fallback when `lastTrade` is absent, as it is on plans without trades | No prices on those plans | Fall back to minute bar, day bar, previous close (§7) |
| 5 | A ticker removed while a poll is in flight is written back to the cache | It stays in the stream until restart | Check the tracked set before writing (§7) |
| 6 | `cache.remove()` does not bump the version, and an empty cache is never sent | Clients learn of a removal late, or never for the last ticker | Bump the version, send `{}` (§4, §8) |
| 7 | "Daily change" on Massive is measured from app start, not the previous close | Misleading percentages | Optional `session_open` argument (§4) |

Smaller additions: ticker validation and reconciliation (`tickers.py`, §5), a configurable poll interval (`MASSIVE_POLL_INTERVAL`, §9), and `app/main.py` wiring (§10).

The code here was assembled from a scratch copy of the backend, where the full suite (106 tests, 22 of them new) and `ruff` pass. It has **not** been applied to `backend/`, and it has not been run against the live Massive API.

## 2. Architecture

```
          MarketDataSource (interface)
          ├── SimulatorDataSource   every 500ms
          └── MassiveDataSource     every 15s (configurable)
                     │ writes
                     ▼
                PriceCache  (in memory, latest price per ticker)
                     │ reads
      ┌──────────────┼────────────────┐
      ▼              ▼                ▼
 SSE stream   portfolio valuation   trade execution
```

Rules that keep this simple:

- **Sources push, consumers read the cache.** Nothing outside `app/market` asks a source for a price or knows which source is active.
- **The tracked set is the watchlist plus open positions.** A held ticker needs a price even when it is not watched.
- **One process.** The cache and the source live in memory, so run a single uvicorn worker.

| File | Contents | Change |
|---|---|---|
| `models.py` | `PriceUpdate` | Comment only |
| `cache.py` | `PriceCache` | Items 6, 7 |
| `interface.py` | `MarketDataSource` | None |
| `tickers.py` | `validate_ticker`, `reconcile_tickers` | New |
| `seed_prices.py` | Simulator constants | None |
| `simulator.py` | `GBMSimulator`, `SimulatorDataSource` | Normalises tickers |
| `massive_client.py` | `MassiveDataSource` | Items 1–5, 7 |
| `factory.py` | `create_market_data_source` | Poll interval |
| `stream.py` | `create_stream_router` | Item 6 |
| `__init__.py` | Public exports | Two new exports |

Dependencies, already in `pyproject.toml`: `fastapi`, `uvicorn[standard]`, `numpy`, `massive`. Section 7 depends on the behaviour of `massive` 2.2.0, which `uv.lock` pins.

## 3. Data model: `models.py`

`PriceUpdate` is the only type that leaves this layer. Derived values are properties, so they can't disagree with the prices.

```python
# backend/app/market/models.py
"""Data models for market data."""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """Immutable snapshot of a single ticker's price at a point in time."""

    ticker: str
    price: float
    previous_price: float
    timestamp: float = field(default_factory=time.time)  # Unix seconds
    # Baseline for the daily change: previous close (Massive) or the first price
    # recorded since the ticker started being tracked (simulator).
    # Defaults to previous_price when not supplied (PriceCache always supplies it).
    session_open: float | None = None

    def __post_init__(self) -> None:
        if self.session_open is None:
            object.__setattr__(self, "session_open", self.previous_price)

    @property
    def change(self) -> float:
        """Absolute price change from previous update."""
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        """Percentage change from previous update."""
        if self.previous_price == 0:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> str:
        """'up', 'down', or 'flat'."""
        if self.price > self.previous_price:
            return "up"
        elif self.price < self.previous_price:
            return "down"
        return "flat"

    @property
    def session_change_percent(self) -> float:
        """Percentage change from the session open price."""
        if not self.session_open:
            return 0.0
        return round((self.price - self.session_open) / self.session_open * 100, 4)

    def to_dict(self) -> dict:
        """Serialize for JSON / SSE transmission."""
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "timestamp": self.timestamp,
            "change": self.change,
            "change_percent": self.change_percent,
            "direction": self.direction,
            "session_open": self.session_open,
            "session_change_percent": self.session_change_percent,
        }
```

`change` and `direction` compare with the **previous update** and drive the price flash. `session_change_percent` compares with the **baseline** and is the "daily change %" to show in the watchlist. All percentages are already multiplied by 100 (`1.5` means 1.5%).

## 4. Price cache: `cache.py`

```python
# backend/app/market/cache.py
"""Thread-safe in-memory price cache."""

from __future__ import annotations

import time
from threading import Lock

from .models import PriceUpdate


class PriceCache:
    """Thread-safe in-memory cache of the latest price for each ticker.

    Writers: SimulatorDataSource or MassiveDataSource (one at a time).
    Readers: SSE streaming endpoint, portfolio valuation, trade execution.
    """

    def __init__(self) -> None:
        self._prices: dict[str, PriceUpdate] = {}
        self._lock = Lock()
        self._version: int = 0  # Monotonically increasing; bumped on every change

    def update(
        self,
        ticker: str,
        price: float,
        timestamp: float | None = None,
        session_open: float | None = None,
    ) -> PriceUpdate:
        """Record a new price for a ticker. Returns the created PriceUpdate.

        Automatically computes direction and change from the previous price.
        If this is the first update for the ticker, previous_price == price (direction='flat').

        session_open is the baseline for the daily change %. A source that knows the real
        baseline (Massive: previous close) passes it on every update. Otherwise the first
        price seen is used and kept until remove() discards the entry.
        """
        with self._lock:
            ts = timestamp or time.time()
            prev = self._prices.get(ticker)
            previous_price = prev.price if prev else price
            if session_open is None:
                session_open = prev.session_open if prev else price

            update = PriceUpdate(
                ticker=ticker,
                price=round(price, 2),
                previous_price=round(previous_price, 2),
                timestamp=ts,
                session_open=round(session_open, 2),
            )
            self._prices[ticker] = update
            self._version += 1
            return update

    def get(self, ticker: str) -> PriceUpdate | None:
        """Get the latest price for a single ticker, or None if unknown."""
        with self._lock:
            return self._prices.get(ticker)

    def get_all(self) -> dict[str, PriceUpdate]:
        """Snapshot of all current prices. Returns a shallow copy."""
        with self._lock:
            return dict(self._prices)

    def get_price(self, ticker: str) -> float | None:
        """Convenience: get just the price float, or None."""
        update = self.get(ticker)
        return update.price if update else None

    def remove(self, ticker: str) -> None:
        """Remove a ticker. Bumps the version so SSE clients see the removal."""
        with self._lock:
            if self._prices.pop(ticker, None) is not None:
                self._version += 1

    @property
    def version(self) -> int:
        """Current version counter. Useful for SSE change detection."""
        return self._version

    def __len__(self) -> int:
        with self._lock:
            return len(self._prices)

    def __contains__(self, ticker: str) -> bool:
        with self._lock:
            return ticker in self._prices
```

- **Why a `threading.Lock`:** critical sections are tiny and never await, so it is safe on the event loop, and it stays correct if a source ever writes from a worker thread.
- **Why a version counter:** the SSE loop compares one integer to know whether anything changed. This matters with Massive, where updates come 15 seconds apart.
- **Baseline:** Massive passes `session_open` (the previous close) on every poll, so it rolls over by itself each trading day. The simulator omits it, so the first price is the baseline.

## 5. Unified interface: `interface.py` and `tickers.py`

```python
# backend/app/market/interface.py
"""Abstract interface for market data sources."""

from __future__ import annotations

from abc import ABC, abstractmethod


class MarketDataSource(ABC):
    """Contract for market data providers.

    Implementations push price updates into a shared PriceCache on their own
    schedule. Downstream code never calls the data source directly for prices —
    it reads from the cache.

    Lifecycle:
        source = create_market_data_source(cache)
        await source.start(["AAPL", "GOOGL", ...])
        # ... app runs ...
        await source.add_ticker("TSLA")
        await source.remove_ticker("GOOGL")
        # ... app shutting down ...
        await source.stop()
    """

    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Begin producing price updates for the given tickers.

        Starts a background task that periodically writes to the PriceCache.
        Must be called exactly once. Calling start() twice is undefined behavior.
        """

    @abstractmethod
    async def stop(self) -> None:
        """Stop the background task and release resources.

        Safe to call multiple times. After stop(), the source will not write
        to the cache again.
        """

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Add a ticker to the active set. No-op if already present.

        The next update cycle will include this ticker.
        """

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Remove a ticker from the active set. No-op if not present.

        Also removes the ticker from the PriceCache.
        """

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Return the current list of actively tracked tickers."""
```

```python
# backend/app/market/tickers.py
"""Ticker normalisation, validation and tracked-set reconciliation."""

from __future__ import annotations

import re
from collections.abc import Iterable

from .interface import MarketDataSource

# 1-5 letters, optionally a share class: AAPL, V, BRK.B
_TICKER_RE = re.compile(r"[A-Z]{1,5}(\.[A-Z]{1,2})?")


def normalize_ticker(raw: str) -> str:
    """Canonical form used as the key everywhere: trimmed, upper case."""
    return raw.strip().upper()


def validate_ticker(raw: str) -> str:
    """Normalise and check the format. Raises ValueError if malformed.

    Call this at the API boundary (watchlist, trade, LLM actions). It checks the
    format only: it can't tell whether the symbol is really listed.
    """
    ticker = normalize_ticker(raw)
    if not _TICKER_RE.fullmatch(ticker):
        raise ValueError(f"Invalid ticker: {raw!r}")
    return ticker


async def reconcile_tickers(source: MarketDataSource, wanted: Iterable[str]) -> None:
    """Make the source track exactly `wanted` (watchlist plus open positions).

    Call after any committed change to the watchlist or positions.
    """
    target = {normalize_ticker(t) for t in wanted}
    current = set(source.get_tickers())
    for ticker in sorted(target - current):
        await source.add_ticker(ticker)
    for ticker in sorted(current - target):
        await source.remove_ticker(ticker)
```

How the two implementations differ behind the interface:

| | Simulator | Massive |
|---|---|---|
| Price after `start()` | Always | If the first poll succeeds |
| Price after `add_ticker()` | Immediately | On the next poll, up to one interval later |
| Unknown but well-formed ticker (`ZZZZ`) | Invents a price of $50–300 | Never gets a price; logged on each poll |
| Baseline for daily change | First simulated price | Previous close |

So callers must always handle `cache.get_price(ticker) is None`.

`reconcile_tickers` lets the routes avoid case-by-case logic such as "removed from the watchlist, but still held" or "sold out, and not watched". They commit their database change, then pass in the full wanted set.

## 6. Simulator

### 6.1 The model

Each price follows geometric Brownian motion:

```
S(t+dt) = S(t) * exp((mu - sigma²/2) * dt + sigma * sqrt(dt) * Z)
```

`mu` is annual drift, `sigma` annual volatility, and `dt` is 500ms as a fraction of a trading year: `0.5 / (252 * 6.5 * 3600) ≈ 8.48e-8`. Prices are multiplied by an exponential, so they never go negative.

Tickers move together because their random draws are correlated: with correlation matrix `C` and `L = cholesky(C)`, `L @ z` turns independent draws `z` into correlated ones.

**Worked example.** For AAPL at $190 with `sigma = 0.22`, one tick has a standard deviation of `190 * 0.22 * sqrt(8.48e-8) ≈ $0.012`: about a cent, so some ticks round to no change. Random events of 2–5% add the drama: at probability 0.001 per ticker per tick, ten tickers produce about one every 50 seconds.

### 6.2 Constants: `seed_prices.py`

```python
# backend/app/market/seed_prices.py
"""Seed prices and per-ticker parameters for the market simulator."""

# Realistic starting prices for the default watchlist (as of project creation)
SEED_PRICES: dict[str, float] = {
    "AAPL": 190.00,
    "GOOGL": 175.00,
    "MSFT": 420.00,
    "AMZN": 185.00,
    "TSLA": 250.00,
    "NVDA": 800.00,
    "META": 500.00,
    "JPM": 195.00,
    "V": 280.00,
    "NFLX": 600.00,
}

# Per-ticker GBM parameters
# sigma: annualized volatility (higher = more price movement)
# mu: annualized drift / expected return
TICKER_PARAMS: dict[str, dict[str, float]] = {
    "AAPL": {"sigma": 0.22, "mu": 0.05},
    "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT": {"sigma": 0.20, "mu": 0.05},
    "AMZN": {"sigma": 0.28, "mu": 0.05},
    "TSLA": {"sigma": 0.50, "mu": 0.03},  # High volatility
    "NVDA": {"sigma": 0.40, "mu": 0.08},  # High volatility, strong drift
    "META": {"sigma": 0.30, "mu": 0.05},
    "JPM": {"sigma": 0.18, "mu": 0.04},  # Low volatility (bank)
    "V": {"sigma": 0.17, "mu": 0.04},  # Low volatility (payments)
    "NFLX": {"sigma": 0.35, "mu": 0.05},
}

# Default parameters for tickers not in the list above (dynamically added)
DEFAULT_PARAMS: dict[str, float] = {"sigma": 0.25, "mu": 0.05}

# Correlation groups for the simulator's Cholesky decomposition
# Tickers in the same group have higher intra-group correlation
CORRELATION_GROUPS: dict[str, set[str]] = {
    "tech": {"AAPL", "GOOGL", "MSFT", "AMZN", "META", "NVDA", "NFLX"},
    "finance": {"JPM", "V"},
}

# Correlation coefficients
INTRA_TECH_CORR = 0.6  # Tech stocks move together
INTRA_FINANCE_CORR = 0.5  # Finance stocks move together
CROSS_GROUP_CORR = 0.3  # Between sectors / unknown tickers
TSLA_CORR = 0.3  # TSLA does its own thing
```

### 6.3 Engine and data source: `simulator.py`

`GBMSimulator` is pure, synchronous maths. `SimulatorDataSource` runs it in an asyncio task.

```python
# backend/app/market/simulator.py
"""GBM-based market simulator."""

from __future__ import annotations

import asyncio
import logging
import math
import random

import numpy as np

from .cache import PriceCache
from .interface import MarketDataSource
from .seed_prices import (
    CORRELATION_GROUPS,
    CROSS_GROUP_CORR,
    DEFAULT_PARAMS,
    INTRA_FINANCE_CORR,
    INTRA_TECH_CORR,
    SEED_PRICES,
    TICKER_PARAMS,
    TSLA_CORR,
)
from .tickers import normalize_ticker

logger = logging.getLogger(__name__)


class GBMSimulator:
    """Geometric Brownian Motion simulator for correlated stock prices.

    Math:
        S(t+dt) = S(t) * exp((mu - sigma^2/2) * dt + sigma * sqrt(dt) * Z)

    Where:
        S(t)   = current price
        mu     = annualized drift (expected return)
        sigma  = annualized volatility
        dt     = time step as fraction of a trading year
        Z      = correlated standard normal random variable

    The tiny dt (~8.5e-8 for 500ms ticks over 252 trading days * 6.5h/day)
    produces sub-cent moves per tick that accumulate naturally over time.
    """

    # 500ms expressed as a fraction of a trading year
    # 252 trading days * 6.5 hours/day * 3600 seconds/hour = 5,896,800 seconds
    TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600  # 5,896,800
    DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR  # ~8.48e-8

    def __init__(
        self,
        tickers: list[str],
        dt: float = DEFAULT_DT,
        event_probability: float = 0.001,
    ) -> None:
        self._dt = dt
        self._event_prob = event_probability

        # Per-ticker state
        self._tickers: list[str] = []
        self._prices: dict[str, float] = {}
        self._params: dict[str, dict[str, float]] = {}

        # Cholesky decomposition of the correlation matrix (for correlated moves)
        self._cholesky: np.ndarray | None = None

        # Initialize all starting tickers
        for ticker in tickers:
            self._add_ticker_internal(ticker)
        self._rebuild_cholesky()

    # --- Public API ---

    def step(self) -> dict[str, float]:
        """Advance all tickers by one time step. Returns {ticker: new_price}.

        This is the hot path — called every 500ms. Keep it fast.
        """
        n = len(self._tickers)
        if n == 0:
            return {}

        # Generate n independent standard normal draws
        z_independent = np.random.standard_normal(n)

        # Apply Cholesky to get correlated draws
        if self._cholesky is not None:
            z_correlated = self._cholesky @ z_independent
        else:
            z_correlated = z_independent

        result: dict[str, float] = {}
        for i, ticker in enumerate(self._tickers):
            params = self._params[ticker]
            mu = params["mu"]
            sigma = params["sigma"]

            # GBM: S(t+dt) = S(t) * exp((mu - 0.5*sigma^2)*dt + sigma*sqrt(dt)*Z)
            drift = (mu - 0.5 * sigma**2) * self._dt
            diffusion = sigma * math.sqrt(self._dt) * z_correlated[i]
            self._prices[ticker] *= math.exp(drift + diffusion)

            # Random event: ~0.1% chance per tick per ticker
            # With 10 tickers at 2 ticks/sec, expect an event ~every 50 seconds
            if random.random() < self._event_prob:
                shock_magnitude = random.uniform(0.02, 0.05)
                shock_sign = random.choice([-1, 1])
                self._prices[ticker] *= 1 + shock_magnitude * shock_sign
                logger.debug(
                    "Random event on %s: %.1f%% %s",
                    ticker,
                    shock_magnitude * 100,
                    "up" if shock_sign > 0 else "down",
                )

            result[ticker] = round(self._prices[ticker], 2)

        return result

    def add_ticker(self, ticker: str) -> None:
        """Add a ticker to the simulation. Rebuilds the correlation matrix."""
        if ticker in self._prices:
            return
        self._add_ticker_internal(ticker)
        self._rebuild_cholesky()

    def remove_ticker(self, ticker: str) -> None:
        """Remove a ticker from the simulation. Rebuilds the correlation matrix."""
        if ticker not in self._prices:
            return
        self._tickers.remove(ticker)
        del self._prices[ticker]
        del self._params[ticker]
        self._rebuild_cholesky()

    def get_price(self, ticker: str) -> float | None:
        """Current price for a ticker, or None if not tracked."""
        return self._prices.get(ticker)

    def get_tickers(self) -> list[str]:
        """Return the list of currently tracked tickers."""
        return list(self._tickers)

    # --- Internals ---

    def _add_ticker_internal(self, ticker: str) -> None:
        """Add a ticker without rebuilding Cholesky (for batch initialization)."""
        if ticker in self._prices:
            return
        self._tickers.append(ticker)
        self._prices[ticker] = SEED_PRICES.get(ticker, random.uniform(50.0, 300.0))
        self._params[ticker] = TICKER_PARAMS.get(ticker, dict(DEFAULT_PARAMS))

    def _rebuild_cholesky(self) -> None:
        """Rebuild the Cholesky decomposition of the ticker correlation matrix.

        Called whenever tickers are added or removed. O(n^2) but n < 50.
        """
        n = len(self._tickers)
        if n <= 1:
            self._cholesky = None
            return

        # Build the correlation matrix
        corr = np.eye(n)
        for i in range(n):
            for j in range(i + 1, n):
                rho = self._pairwise_correlation(self._tickers[i], self._tickers[j])
                corr[i, j] = rho
                corr[j, i] = rho

        self._cholesky = np.linalg.cholesky(corr)

    @staticmethod
    def _pairwise_correlation(t1: str, t2: str) -> float:
        """Determine correlation between two tickers based on sector grouping.

        Correlation structure:
          - Same tech sector:   0.6
          - Same finance sector: 0.5
          - TSLA with anything: 0.3 (it does its own thing)
          - Cross-sector:       0.3
          - Unknown tickers:    0.3
        """
        tech = CORRELATION_GROUPS["tech"]
        finance = CORRELATION_GROUPS["finance"]

        # TSLA is in tech set but behaves independently
        if t1 == "TSLA" or t2 == "TSLA":
            return TSLA_CORR

        if t1 in tech and t2 in tech:
            return INTRA_TECH_CORR
        if t1 in finance and t2 in finance:
            return INTRA_FINANCE_CORR

        return CROSS_GROUP_CORR


class SimulatorDataSource(MarketDataSource):
    """MarketDataSource backed by the GBM simulator.

    Runs a background asyncio task that calls GBMSimulator.step() every
    `update_interval` seconds and writes results to the PriceCache.
    """

    def __init__(
        self,
        price_cache: PriceCache,
        update_interval: float = 0.5,
        event_probability: float = 0.001,
    ) -> None:
        self._cache = price_cache
        self._interval = update_interval
        self._event_prob = event_probability
        self._sim: GBMSimulator | None = None
        self._task: asyncio.Task | None = None

    async def start(self, tickers: list[str]) -> None:
        tickers = [normalize_ticker(t) for t in tickers]
        self._sim = GBMSimulator(
            tickers=tickers,
            event_probability=self._event_prob,
        )
        # Seed the cache with initial prices so SSE has data immediately
        for ticker in tickers:
            price = self._sim.get_price(ticker)
            if price is not None:
                self._cache.update(ticker=ticker, price=price)
        self._task = asyncio.create_task(self._run_loop(), name="simulator-loop")
        logger.info("Simulator started with %d tickers", len(tickers))

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.info("Simulator stopped")

    async def add_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        if self._sim and ticker not in self._sim.get_tickers():
            self._sim.add_ticker(ticker)
            # Seed cache immediately so the ticker has a price right away
            price = self._sim.get_price(ticker)
            if price is not None:
                self._cache.update(ticker=ticker, price=price)
            logger.info("Simulator: added ticker %s", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        if self._sim:
            self._sim.remove_ticker(ticker)
        self._cache.remove(ticker)
        logger.info("Simulator: removed ticker %s", ticker)

    def get_tickers(self) -> list[str]:
        return self._sim.get_tickers() if self._sim else []

    async def _run_loop(self) -> None:
        """Core loop: step the simulation, write to cache, sleep."""
        while True:
            try:
                if self._sim:
                    prices = self._sim.step()
                    for ticker, price in prices.items():
                        self._cache.update(ticker=ticker, price=price)
            except Exception:
                logger.exception("Simulator step failed")
            await asyncio.sleep(self._interval)
```

- The simulator keeps full-precision prices and rounds only its output. Otherwise cent-sized moves would be lost to rounding.
- An exception in one step is logged and the loop continues.
- Prices restart from the seeds when the app restarts, while positions persist in SQLite. Unrealised P&L therefore jumps after a restart. That is acceptable for a simulator; persisting prices would be the fix.

## 7. Massive API client: `massive_client.py`

### 7.1 The endpoint

One request covers every tracked ticker, which is what makes a 5-requests-per-minute limit workable:

```
GET https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT
Authorization: Bearer <MASSIVE_API_KEY>
```

```json
{
  "status": "OK",
  "tickers": [{
    "ticker": "AAPL",
    "updated": 1605192894630916600,
    "day":       {"o": 119.62, "h": 120.53, "l": 118.81, "c": 120.42, "v": 28727868},
    "lastTrade": {"p": 120.47, "s": 236, "t": 1605192894630916600, "x": 10},
    "min":       {"c": 120.40, "t": 1605192840000},
    "prevDay":   {"c": 119.49}
  }]
}
```

How the Python client names the fields used here:

| JSON | Python attribute | Notes |
|---|---|---|
| `lastTrade.p` | `snap.last_trade.price` | Only on plans that include trades |
| `lastTrade.t` | `snap.last_trade.sip_timestamp` | Nanoseconds. There is no `.timestamp` |
| `min.c`, `min.t` | `snap.min.close`, `snap.min.timestamp` | Milliseconds |
| `day.c` | `snap.day.close` | There is no `day.previous_close` |
| `prevDay.c` | `snap.prev_day.close` | Baseline for the daily change |
| `updated` | `snap.updated` | Nanoseconds |

`planning/archive/MASSIVE_API.md` shows different field names and units. Use this table instead.

### 7.2 Plans

| Plan | Requests | Snapshot endpoint | `lastTrade` |
|---|---|---|---|
| Basic (free) | 5/min | **Not listed as included** | – |
| Starter | Unlimited | Yes, 15 minutes delayed | No, uses the minute bar |
| Developer, Advanced | Unlimited | Yes | Yes |

This comes from web search summaries of Massive's [pricing page](https://massive.com/pricing) and [knowledge base](https://massive.com/knowledge-base/article/does-polygon-have-an-endpoint-that-returns-the-latest-trades-quotes-and-aggregates-in-one-request); the pages themselves were not reachable from the development environment. Check with a real key.

If it is right, PLAN.md's "free tier: poll every 15 seconds" cannot work, since a free key would be refused on every poll. See the open decision in §13.

### 7.3 Implementation

```python
# backend/app/market/massive_client.py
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
```

### 7.4 Failure behaviour

| Situation | Result |
|---|---|
| Bad key, or plan without snapshots | Error logged on each poll with the API's message; no prices |
| Rate limited (429) | One request spent; next try after the interval |
| Network error or timeout | Logged; cached prices stay and the next poll retries |
| Unknown ticker | Left out of the response; warning names it; others unaffected |
| Market closed | Last trade repeats, so `direction` is `flat` |
| Overnight snapshot reset | Falls back to the previous close |

`start()` waits for the first poll, so an unreachable API can delay app startup by up to the client's 10-second connect and read timeouts.

Cancelling a poll does not stop its worker thread, but the result is discarded, so `stop()` still guarantees no later cache writes.

## 8. SSE stream: `stream.py`

```python
# backend/app/market/stream.py
"""SSE streaming endpoint for live price updates."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache

logger = logging.getLogger(__name__)

# Maximum gap between events. If no price has changed for this long (e.g. Massive
# polling every 15s, or a closed market), a `heartbeat` event is sent so the client
# can tell a quiet stream from a dead one.
HEARTBEAT_INTERVAL = 2.0


def create_stream_router(price_cache: PriceCache) -> APIRouter:
    """Create the SSE streaming router with a reference to the price cache.

    This factory pattern lets us inject the PriceCache without globals. A new
    router is created on every call, so building several apps (e.g. in tests)
    never registers the route twice.
    """
    router = APIRouter(prefix="/api/stream", tags=["streaming"])

    @router.get("/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        """SSE endpoint for live price updates.

        Streams all tracked ticker prices every ~500ms. The client connects
        with EventSource and receives events in the format:

            data: {"AAPL": {"ticker": "AAPL", "price": 190.50, ...}, ...}

        When no price has changed for HEARTBEAT_INTERVAL seconds it sends a
        named event instead, which clients listen for with
        addEventListener("heartbeat", ...):

            event: heartbeat
            data: {}

        Includes a retry directive so the browser auto-reconnects on
        disconnection (EventSource built-in behavior).
        """
        return StreamingResponse(
            _generate_events(price_cache, request),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",  # Disable nginx buffering if proxied
            },
        )

    return router


async def _generate_events(
    price_cache: PriceCache,
    request: Request,
    interval: float = 0.5,
    heartbeat_interval: float = HEARTBEAT_INTERVAL,
) -> AsyncGenerator[str, None]:
    """Async generator that yields SSE-formatted price events.

    Checks the cache every `interval` seconds and sends all prices when any has
    changed. If nothing has been sent for `heartbeat_interval` seconds, sends a
    `heartbeat` event. Stops when the client disconnects (detected via
    request.is_disconnected()).
    """
    # Tell the client to retry after 1 second if the connection drops
    yield "retry: 1000\n\n"

    last_version = 0  # A cache that was never written to has version 0
    loop = asyncio.get_running_loop()
    last_sent = loop.time()
    client_ip = request.client.host if request.client else "unknown"
    logger.info("SSE client connected: %s", client_ip)

    try:
        while True:
            # Check for client disconnect
            if await request.is_disconnected():
                logger.info("SSE client disconnected: %s", client_ip)
                break

            current_version = price_cache.version
            if current_version != last_version:
                last_version = current_version
                prices = price_cache.get_all()

                # May be {}: that tells clients the last ticker was removed
                data = {ticker: update.to_dict() for ticker, update in prices.items()}
                yield f"data: {json.dumps(data)}\n\n"
                last_sent = loop.time()

            if loop.time() - last_sent >= heartbeat_interval:
                yield "event: heartbeat\ndata: {}\n\n"
                last_sent = loop.time()

            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        logger.info("SSE stream cancelled for: %s", client_ip)
```

### Wire format (the frontend contract)

`GET /api/stream/prices` sends one batched event per change, keyed by ticker. Every event is a **full snapshot**: a ticker missing from it is no longer tracked, and `{}` means nothing is.

```
retry: 1000

data: {"AAPL": {"ticker": "AAPL", "price": 190.52, "previous_price": 190.5, "timestamp": 1798673809.35, "change": 0.02, "change_percent": 0.0105, "direction": "up", "session_open": 190.0, "session_change_percent": 0.2737}}

event: heartbeat
data: {}
```

`timestamp` is Unix **seconds**; multiply by 1000 for a JavaScript `Date`. Heartbeats are named events, so `onmessage` never receives them.

```typescript
const events = new EventSource("/api/stream/prices");
events.onmessage = (e) => {
  const prices: Record<string, PriceUpdate> = JSON.parse(e.data);
  setPrices(prices); // Replace, don't merge: removed tickers must disappear
};
events.addEventListener("heartbeat", () => markAlive());
events.onerror = () => setStatus("reconnecting"); // The browser retries by itself
```

The stream includes held tickers that are not on the watchlist, so render watchlist rows from `GET /api/watchlist` and use the stream only for prices.

## 9. Factory and configuration: `factory.py`, `__init__.py`

```python
# backend/app/market/factory.py
"""Factory for creating market data sources."""

from __future__ import annotations

import logging
import os

from .cache import PriceCache
from .interface import MarketDataSource
from .massive_client import MassiveDataSource
from .simulator import SimulatorDataSource

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL = 15.0  # Seconds; 4 requests/min, under a 5/min limit
MIN_POLL_INTERVAL = 1.0


def _poll_interval() -> float:
    """MASSIVE_POLL_INTERVAL in seconds, or the default if unset or invalid."""
    raw = os.environ.get("MASSIVE_POLL_INTERVAL", "").strip()
    if not raw:
        return DEFAULT_POLL_INTERVAL
    try:
        value = float(raw)
    except ValueError:
        value = 0.0
    if not MIN_POLL_INTERVAL <= value < float("inf"):
        logger.warning("Ignoring invalid MASSIVE_POLL_INTERVAL=%r", raw)
        return DEFAULT_POLL_INTERVAL
    return value


def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    """Create the appropriate market data source based on environment variables.

    - MASSIVE_API_KEY set and non-empty → MassiveDataSource (real market data)
    - Otherwise → SimulatorDataSource (GBM simulation)

    Returns an unstarted source. Caller must await source.start(tickers).
    """
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()

    if api_key:
        logger.info("Market data source: Massive API (real data)")
        return MassiveDataSource(
            api_key=api_key,
            price_cache=price_cache,
            poll_interval=_poll_interval(),
        )
    else:
        logger.info("Market data source: GBM Simulator")
        return SimulatorDataSource(price_cache=price_cache)
```

```python
# backend/app/market/__init__.py
"""Market data subsystem for FinAlly.

Public API:
    PriceUpdate         - Immutable price snapshot dataclass
    PriceCache          - Thread-safe in-memory price store
    MarketDataSource    - Abstract interface for data providers
    create_market_data_source - Factory that selects simulator or Massive
    create_stream_router - FastAPI router factory for SSE endpoint
    validate_ticker     - Normalise and format-check user input
    reconcile_tickers   - Make a source track exactly the wanted tickers
"""

from .cache import PriceCache
from .factory import create_market_data_source
from .interface import MarketDataSource
from .models import PriceUpdate
from .stream import create_stream_router
from .tickers import reconcile_tickers, validate_ticker

__all__ = [
    "PriceUpdate",
    "PriceCache",
    "MarketDataSource",
    "create_market_data_source",
    "create_stream_router",
    "validate_ticker",
    "reconcile_tickers",
]
```

| Variable | Default | Effect |
|---|---|---|
| `MASSIVE_API_KEY` | empty | Set: Massive. Empty or blank: simulator |
| `MASSIVE_POLL_INTERVAL` | `15` | Seconds between polls, at least 1. New: PLAN.md asks for a configurable interval but names no variable. Add it to `.env.example` |

## 10. Integration with the backend

### 10.1 App wiring: `app/main.py`

```python
# backend/app/main.py
"""FastAPI application: market data wiring."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from app.market import (
    MarketDataSource,
    PriceCache,
    create_market_data_source,
    create_stream_router,
)


async def load_tracked_tickers() -> list[str]:
    """Watchlist plus open positions. Replace the body with the SQL in section 10.2."""
    return ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "NVDA", "META", "JPM", "V", "NFLX"]


def create_app() -> FastAPI:
    cache = PriceCache()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        # Initialise the database here, before reading the tickers
        source = create_market_data_source(cache)
        await source.start(await load_tracked_tickers())
        app.state.market_source = source
        try:
            yield
        finally:
            await source.stop()

    app = FastAPI(title="FinAlly", lifespan=lifespan)
    app.state.price_cache = cache
    app.include_router(create_stream_router(cache))
    # Other API routers go here. The static mount must come last: a mount at "/"
    # matches every path, so it hides any route registered after it.
    # app.mount("/", StaticFiles(directory="static", html=True), name="static")
    return app


# Dependencies for other routers: Depends(get_price_cache), Depends(get_market_source)
def get_price_cache(request: Request) -> PriceCache:
    return request.app.state.price_cache


def get_market_source(request: Request) -> MarketDataSource:
    return request.app.state.market_source


app = create_app()
```

Two traps:

- **Register the stream router before the static mount.** A mount at `/` matches everything, so adding the router inside `lifespan`, as the archived design did, would hide the stream behind the static files.
- **Set a graceful shutdown timeout.** Uvicorn waits for open connections before shutting down, and an SSE connection never ends. With one client connected, the app was still running six seconds after SIGTERM. With the timeout it exits cleanly, apart from a logged `CancelledError`:

```bash
uv run uvicorn app.main:app --host 0.0.0.0 --port 8000 --timeout-graceful-shutdown 3
```

### 10.2 Tracked tickers

```sql
SELECT ticker FROM watchlist WHERE user_id = 'default'
UNION
SELECT ticker FROM positions WHERE user_id = 'default' AND quantity > 0;
```

### 10.3 Watchlist and trades

Illustrative: `db` stands for the database layer, which doesn't exist yet. Manual routes and LLM actions should share these functions.

```python
from app.market import MarketDataSource, PriceCache, reconcile_tickers, validate_ticker


async def add_to_watchlist(db, source: MarketDataSource, cache: PriceCache, raw: str) -> dict:
    ticker = validate_ticker(raw)  # ValueError -> HTTP 422
    db.insert_watchlist(ticker)
    await reconcile_tickers(source, db.tracked_tickers())
    update = cache.get(ticker)  # None until the next poll on Massive
    return {"ticker": ticker, "price": update.price if update else None}


async def remove_from_watchlist(db, source: MarketDataSource, raw: str) -> None:
    db.delete_watchlist(validate_ticker(raw))
    # Still tracked if a position is open
    await reconcile_tickers(source, db.tracked_tickers())


async def execute_trade(
    db, source: MarketDataSource, cache: PriceCache, raw: str, side: str, quantity: float
) -> None:
    ticker = validate_ticker(raw)
    price = cache.get_price(ticker)
    if price is None:
        raise PriceUnavailable(ticker)  # HTTP 409: not tracked, or no price yet
    db.apply_trade(ticker, side, quantity, price)  # One transaction
    # Selling out of an unwatched ticker stops tracking it
    await reconcile_tickers(source, db.tracked_tickers())
```

### 10.4 Portfolio valuation

Take one `cache.get_all()` snapshot per calculation so all positions use prices from the same moment:

```python
def total_value(cash: float, positions: list[Position], cache: PriceCache) -> float:
    prices = cache.get_all()
    value = cash
    for p in positions:
        update = prices.get(p.ticker)
        # No live price yet: value at cost, rather than showing a false loss
        value += p.quantity * (update.price if update else p.avg_cost)
    return round(value, 2)
```

## 11. Testing

Run from `backend/`:

```bash
uv run --extra dev pytest
```

**Test Massive through the real client.** The mocks hid items 1–3. The new tests serve JSON from a local HTTP server, so URL building, field names, units and retries are all exercised.

`tests/market/test_massive_wire.py`:

```python
# backend/tests/market/test_massive_wire.py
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
```

`tests/market/test_tickers.py`:

```python
# backend/tests/market/test_tickers.py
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
```

In the existing `tests/market/test_massive.py`, replace the `MagicMock` helper with one that builds a real client model:

```python
from massive.rest.models import TickerSnapshot


def _make_snapshot(ticker: str, price: float, timestamp_ms: int) -> TickerSnapshot:
    """Build a real client model, so a wrong field name fails the test."""
    return TickerSnapshot.from_dict(
        {"ticker": ticker, "lastTrade": {"p": price, "t": timestamp_ms * 1_000_000}}
    )
```

The other existing tests pass unchanged.

## 12. Implementation order

1. Add `tickers.py`; update `cache.py`, `stream.py`, `simulator.py` and `__init__.py`.
2. Add `test_massive_wire.py` and see it fail, then replace `massive_client.py` and update the `test_massive.py` helper.
3. Update `factory.py` and `.env.example`; add `test_tickers.py`.
4. Add `app/main.py`, then connect the ticker query and routes once the database layer exists.
5. Check by hand: `curl -N localhost:8000/api/stream/prices`, and once more with a real Massive key.
6. Update `backend/CLAUDE.md` and `planning/MARKET_DATA_SUMMARY.md`.

## 13. Decisions

These answer the market data questions in PLAN.md §13.2. They are proposals until PLAN.md is updated.

| PLAN question | Proposal |
|---|---|
| 3. Daily change baseline | Previous close (Massive), first price since tracking began (simulator) |
| 4, 5. SSE payload | One batched full snapshot per event; format in §8 |
| 6. Unknown ticker | Format check only. The simulator invents a price; Massive never provides one |
| 7. Removed but still held | Track the union of watchlist and positions |
| 8. No price yet | Reject the trade with 409 |
| 9. Trading an unwatched ticker | Allowed if held; otherwise add it to the watchlist first |

**Open: what should happen with a free Massive key?** If the free plan has no snapshot access, the app shows no prices and logs errors. This design keeps that behaviour, because silently switching to simulated prices would pass fake data off as real. The recommended follow-up is to say in PLAN.md and `.env.example` that a paid plan is needed, and leave the key empty to use the simulator.
