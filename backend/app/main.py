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
