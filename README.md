# FinAlly — AI Trading Workstation

An AI-powered trading terminal: live streaming prices, a simulated $10k portfolio, and an LLM chat assistant that can analyze positions and execute trades. Built entirely by coding agents as the capstone of an agentic AI coding course.

## Status

| Component | State |
|---|---|
| Market data (GBM simulator, Massive client, price cache, SSE stream) | Built and tested (`backend/app/market/`) |
| Database, portfolio/trading API, watchlist, LLM chat | Planned |
| Next.js frontend, Dockerfile, start/stop scripts, E2E tests | Planned |

The full specification is [`planning/PLAN.md`](planning/PLAN.md).

## Stack

- **Backend:** FastAPI (Python 3.12, `uv`), SQLite, Server-Sent Events
- **Frontend:** Next.js static export, TypeScript, Tailwind, Lightweight Charts
- **AI:** LiteLLM → OpenRouter (`gpt-oss-120b` on Cerebras), structured outputs
- **Deploy:** one Docker container on port 8000

## Getting Started

```bash
cp .env.example .env        # optional; fill in keys as needed

cd backend
uv sync --extra dev
uv run --extra dev pytest   # run the test suite
uv run market_data_demo.py  # live terminal demo of the price simulator
```

## Configuration (`.env`)

| Variable | Purpose |
|---|---|
| `OPENROUTER_API_KEY` | Enables AI chat. Without it the app runs but chat returns `503`. |
| `MASSIVE_API_KEY` | Real market data via Massive (Polygon.io). Empty = built-in simulator. |
| `LLM_MOCK` | `true` for deterministic mock chat responses (tests, no key needed). |
| `DB_PATH` | SQLite file location. Defaults to `db/finally.db`. |

## Layout

```
backend/    FastAPI uv project (market data in app/market/)
planning/   Spec and agent docs (PLAN.md, MARKET_DATA_SUMMARY.md)
db/         Local SQLite location (gitignored)
```

## License

See [LICENSE](LICENSE).
