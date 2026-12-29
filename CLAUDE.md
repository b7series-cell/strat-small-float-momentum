# Small Float Momentum — Project Guide

Real-time US stock scanner & interactive chart indicator (Python, FastAPI). Defaults to **Webull OpenAPI** (`DATA_PROVIDER=webull`) reusing `C:\Claude\webull_test` credentials; **Massive** (`DATA_PROVIDER=massive`) is kept for fallback and `run_demo.bat`.

## Commands
- Live (Webull): `run.bat` (or `.venv\Scripts\python -m app.main`) -> http://127.0.0.1:8600
- Demo (simulated): `run_demo.bat` -> http://127.0.0.1:8602 (mock feed on 8601)
- Tests: `.venv\Scripts\python -m pytest -v`

## Architecture
- `app/indicator.py` holds ALL VWAP, bar aggregation, consolidation-base detection, volume-confirmed breakout, position sizing, and halt-trail logic. Pure (no network, no wall clock).
- `app/engine.py` holds ALL scan rules (`hod`, `gappers`, `pmh`, `halts`, `pm_movers`, `rvol_movers`, `near_high_vwap`, `active_setups`) and `chart_payload`. Pure (no network, no wall clock).
- `app/webull_feed.py` is the only file that talks to Webull (market data only; SDK logging silenced so keys/tokens never leak).
- `app/halts.py` fetches Nasdaq's free public RSS trade halts feed.
- `app/massive.py` is the only file that talks to Massive.
- `app/main.py` wires both providers into `Scanner`, serves `/api/state`, `/api/chart/{ticker}`, `/ws`, and optional `APP_PASSWORD` cookie auth.

## Rules
- Never read, print, log, or commit `.env` or `conf/`.
- Market data ONLY on Webull — never add order/account calls and never reset the key.
- Keep Webull rate limits conservative (`SNAPSHOT_CALLS_PER_MIN=120`, `BARS_CALLS_PER_MIN=90`, `STREAM_SYMBOLS=50`) since all local Webull apps share one key.
- All times are `America/New_York` (ET). Session: pre-market 04:00, open 09:30, close 16:00, after-hours 20:00.
- All thresholds live in `app/config.py` (overridable via `.env`).
