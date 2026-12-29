# Small Float Momentum — Indicator & Scanner

> **Interactive Project Overview:** [b7series-cell.github.io/strat-small-float-momentum](https://b7series-cell.github.io/strat-small-float-momentum/) · **5-Year Backtest Report:** [backtest.html](https://b7series-cell.github.io/strat-small-float-momentum/backtest.html)

Real-time US stock scanner and interactive chart indicator built in Python (FastAPI). Defaults to **Webull OpenAPI** for live market data (automatically reusing your existing Webull key & `conf/` token from `C:\Claude\webull_test` without copying secrets), with **Massive (formerly Polygon.io)** supported via `DATA_PROVIDER=massive` and used by the offline demo simulator. Combines all original scan logic from `C:\Claude\Stock Scanner` with the **SMB Capital Low-Float Momentum** setup: 3 video scanners, intraday VWAP, automated tight consolidation-base detection, volume-confirmed breakout alerts, risk/position sizing, and upside halt trailing stops.

## Quick Start

- **Live Webull mode:** double-click `run.bat` → opens `http://127.0.0.1:8600`.
  - Automatically reuses `WEBULL_APP_KEY`, `WEBULL_APP_SECRET`, `WEBULL_REGION`, and `conf/` from `C:\Claude\webull_test` (configurable via `WEBULL_SHARED_DIR` or by setting them in `.env`).
  - Uses conservative rate caps (`SNAPSHOT_CALLS_PER_MIN=120`, `BARS_CALLS_PER_MIN=90`, `STREAM_SYMBOLS=50`) so your single shared Webull App Key stays well under 300 req/min and 5 MQTT connections alongside other apps.
  - **Market data only** — no order or account endpoints are ever called.
- **Demo mode (simulated feed, no API key required):** double-click `run_demo.bat` → opens `http://127.0.0.1:8602`.
  - Starts at `09:38 ET` with scripted examples modeled after the strategy video (`JEM`, `XHG`, `AKAN`, `RUNR`, `BIGC`, plus filtered `ETFX`).
- **Massive mode:** set `DATA_PROVIDER=massive` and `MASSIVE_API_KEY=...` in `.env`.
- **Tests:** `.venv\Scripts\python -m pytest -v`

## Scanners Included

| Tab | Source | Criteria |
| --- | --- | --- |
| **Setups** | Combined | Active `HALT_TRAIL`, `BREAKOUT`, and `BASING` momentum candidates |
| **S1 PM** | Video Scanner 1 | `$1–$20`, PM Chg `≥ 20%`, PM Vol `≥ 500K`, Float `≤ 50M` |
| **S2 RVOL** | Video Scanner 2 | `$1–$20`, Chg `≥ 25%`, Vol `≥ 1M`, Simple Day RVOL `≥ 5x` |
| **S3 Near HOD** | Video Scanner 3 | `$1–$20`, Chg `≥ 20%`, Vol `≥ 2M`, Price `> VWAP`, `≤ 20%` off HOD |
| **Gappers** | Stock Scanner | Gap `≥ 4%`, Price `≥ $1`, Vol `≥ 50K` (official open after 9:30 ET) |

## Alert Streams Included

- **Breakouts** — Volume-confirmed close above a tight above-VWAP consolidation base (`A+` ≥ 4x, `A` ≥ 3x, `B` ≥ 2.5x base avg volume).
- **HOD** — Small-cap high-of-day momentum (`$1–$20`, Float `≤ 50M`, Chg `≥ 5%`, time-adjusted RVOL `≥ 2x`), rapid repeats merged.
- **PMH** — 1-min close above **both** pre-market high and prior-day high on a volume spike between `09:30–09:45 ET`.
- **Halts** — Free public Nasdaq RSS trade halts feed (all US exchanges) in Webull mode; LULD feed in real-time Massive mode.

## Webull Data Notes

- **Market coverage:** Combines Webull's screener lists (`DAY_1`, `PRE_MARKET`, `MIN_5`, `ACTIVE`, plus `AFTER_MARKET` after 16:00 ET) plus any ticker you search on the chart.
- **Float\*:** Uses Webull's `out_standing_shares` as the float proxy when running on Webull (same approach as `Webull Scanner`).
- **Halts:** Polled every 20s from Nasdaq's public RSS feed (`https://www.nasdaqtrader.com/rss.aspx?feed=tradehalts`).

## Layout

```
app/config.py       Settings & shared Webull credential loader (.env)
app/indicator.py    Pure VWAP, bar aggregation, base/breakout & halt-trail logic
app/engine.py       Pure combined scanner + indicator engine (replayable)
app/webull_feed.py  Webull OpenAPI REST + MQTT stream client (market data only)
app/halts.py        Free Nasdaq public RSS trade halts feed
app/massive.py      Massive REST + WebSocket client (optional / demo)
app/main.py         FastAPI server, dual-provider runner, WebSocket live chart stream
app/static/         Self-contained interactive Canvas 2D trading terminal
tools/mock_massive.py   Simulated Massive feed with JEM/XHG/AKAN setups
tests/              Unit & API tests (indicator, engine, massive, webull, routes)
STRATEGY_AND_INDICATOR.md   Full strategy specification & indicator formulas
```
