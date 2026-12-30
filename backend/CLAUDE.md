# Backend — Developer Guide

## Project Setup

```bash
cd backend
uv sync --extra dev   # Install all dependencies including test/lint tools
```

## Market Data API

The market data subsystem lives in `app/market/`. Use these imports:

```python
from app.market import (
    PriceCache, PriceUpdate, MarketDataSource, create_market_data_source,
    validate_ticker, reconcile_tickers,
)
```

### Core Types

- **`PriceUpdate`** — Immutable dataclass: `ticker`, `price`, `previous_price`, `timestamp`, `session_open`, plus properties `change`, `change_percent`, `direction` ("up"/"down"/"flat"), `session_change_percent`, and `to_dict()` for JSON serialization. `*_percent` values are percentages (1.5 = 1.5%).

- **`PriceCache`** — Thread-safe in-memory store. Key methods:
  - `update(ticker, price, timestamp=None, session_open=None) -> PriceUpdate` — `session_open` is the daily change baseline; Massive passes the previous close, otherwise the first price is kept
  - `get(ticker) -> PriceUpdate | None`
  - `get_price(ticker) -> float | None`
  - `get_all() -> dict[str, PriceUpdate]`
  - `remove(ticker)` — also discards the session open, so a re-added ticker starts a new session
  - `version` property — monotonic counter, increments on every update and removal (for SSE change detection)

- **`MarketDataSource`** — Abstract interface implemented by `SimulatorDataSource` and `MassiveDataSource`. Lifecycle: `start(tickers)` -> `add_ticker()` / `remove_ticker()` -> `stop()`.

- **`create_market_data_source(cache)`** — Factory. Returns `MassiveDataSource` if `MASSIVE_API_KEY` is set, otherwise `SimulatorDataSource`. `MASSIVE_POLL_INTERVAL` sets the poll interval in seconds (default 15).

- **`validate_ticker(raw)`** — Normalises and format-checks user input; raises `ValueError`. Use at the API boundary.

- **`reconcile_tickers(source, wanted)`** — Makes the source track exactly `wanted` (watchlist plus open positions). Call after committing any watchlist or position change.

On Massive a newly added ticker has no price until the next poll, so always handle `cache.get_price()` returning `None`.

### SSE Streaming

```python
from app.market import create_stream_router

router = create_stream_router(price_cache)  # Returns a new FastAPI APIRouter on every call
# Endpoint: GET /api/stream/prices (text/event-stream)
```

Sends `retry: 1000`, then a `data:` event with every tracked ticker whenever the cache changes. Each event is a full snapshot: a missing ticker is no longer tracked, and `{}` means none are. After 2s with nothing sent it sends `event: heartbeat` / `data: {}` so clients can tell a quiet stream from a dead one.

`app/main.py` wires this up (`uv run uvicorn app.main:app --timeout-graceful-shutdown 3`; without the timeout an open SSE stream blocks shutdown). Its `load_tracked_tickers()` is a placeholder until the database layer exists. Register routers before any static mount at `/`.

The app must run as a single uvicorn worker: the cache and data source are in-process.

### Seed Data

Default tickers: AAPL, GOOGL, MSFT, AMZN, TSLA, NVDA, META, JPM, V, NFLX. Seed prices and per-ticker volatility/drift params are in `app/market/seed_prices.py`.

## Running Tests

```bash
uv run --extra dev pytest -v              # All tests
uv run --extra dev pytest --cov=app       # With coverage
uv run --extra dev ruff check app/ tests/ # Lint
```

## Demo

```bash
uv run market_data_demo.py   # Live terminal dashboard with simulated prices
```
