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
