"""Web server: runs the combined scanner + indicator and serves the interactive chart dashboard.

Supports two market-data providers (DATA_PROVIDER in .env):
  - webull (default): Webull OpenAPI screeners, snapshots, M1/daily bars, MQTT stream,
                      plus free Nasdaq public trade halts RSS feed.
  - massive:          Massive (formerly Polygon.io) REST + WebSocket (also used by run_demo.bat).

Start with:  python -m app.main
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import date, datetime, timezone
from typing import Optional

import httpx
import uvicorn
from fastapi import FastAPI, Form, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse

from . import halts as nasdaq_halts
from .config import ROOT, Settings
from .engine import AH_END, ET, PM_START, Engine, et_parts
from .massive import MassiveRest, MassiveStream
from .webull_feed import PartialResult, Quote, WebullRest, WebullStream

log = logging.getLogger("scanner")
STATIC = ROOT / "app" / "static"
COOKIE = "scanner_session"

WEBULL_RANKS = ("DAY_1", "PRE_MARKET", "MIN_5", "ACTIVE")
WEBULL_M1_REFRESH_TOP = 60


class Scanner:
    def __init__(self, settings: Settings):
        self.s = settings
        self.provider = settings.data_provider.lower()
        self.engine = Engine(settings.scan, on_alert=self._on_alert)
        self.rest = MassiveRest(settings.api_key, settings.rest_url, settings.cache_dir)
        self.stream = MassiveStream(
            settings.api_key,
            settings.ws_url,
            self.engine.on_agg,
            self.engine.on_luld,
            halts=not settings.delayed,
        )
        # Webull state
        self.wb_rest: Optional[WebullRest] = None
        self.wb_stream: Optional[WebullStream] = None
        self.wb_universe: list[str] = []
        self.wb_seen_halts: set[tuple[str, str, int]] = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._stream_status = "starting"
        self._stream_detail = ""

        self.clients: dict[WebSocket, dict] = {}
        self.pending: dict[int, dict] = {}
        self.clock_offset_ms = (
            -settings.delay_minutes * 60_000
            if (self.provider == "massive" and settings.delayed)
            else 0
        )
        self.demo = False
        self.loaded_date = ""
        self.phase = "starting"
        self.error = ""
        self.backfill_q: asyncio.Queue[str] = asyncio.Queue()
        self.backfill_seen: set[str] = set()
        self.ref_counts = {"types": 0, "floats": 0, "daily": 0}
        self.tasks: list[asyncio.Task] = []

    # ---- clock ----
    def now_ms(self) -> int:
        return int(time.time() * 1000) + self.clock_offset_ms

    def today(self) -> tuple[str, int]:
        return et_parts(self.now_ms())

    def session_date(self) -> date:
        return date.fromisoformat(self.today()[0])

    # ---- lifecycle ----
    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        if self.provider == "webull":
            if not self.s.webull_app_key or not self.s.webull_app_secret:
                self.phase = "no API key"
                self.error = (
                    "Add WEBULL_APP_KEY and WEBULL_APP_SECRET to .env "
                    "(or ensure C:\\Claude\\webull_test\\.env exists) and restart."
                )
                return
            self.tasks.append(asyncio.create_task(self._supervise(self._bootstrap_webull(), "bootstrap")))
            self.tasks.append(asyncio.create_task(self._push_loop()))
            return

        if not self.s.api_key:
            self.phase = "no API key"
            self.error = "Add MASSIVE_API_KEY to the .env file and restart."
            return
        self.tasks.append(asyncio.create_task(self._supervise(self._bootstrap_massive(), "bootstrap")))
        self.tasks.append(asyncio.create_task(self._push_loop()))

    async def stop(self) -> None:
        if self.wb_stream is not None:
            self.wb_stream.stop()
        for t in self.tasks:
            t.cancel()
        await self.rest.close()

    async def _supervise(self, coro, name: str) -> None:
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            log.exception("%s failed", name)
            self.phase = "error"
            self.error = f"{name}: {type(e).__name__}: {e}"

    # ---- quote -> engine adapter (Webull) ----
    def apply_webull_quote(self, sym: str, q: Quote, emit_alerts: bool = True) -> None:
        """Convert a Webull snapshot/stream Quote into an Engine aggregate event."""
        s = self.engine.sym(sym)
        if not s.type:
            s.type = "CS"
        if q.prev_close > 0:
            s.prev_close = q.prev_close
        if q.float_shares and q.float_shares > 0:
            s.float_shares = q.float_shares

        ts_ms = q.ts_ms or self.now_ms()
        if ts_ms > self.engine.now_ms:
            self.engine.now_ms = ts_ms
        if not emit_alerts:
            s.last = q.price
            if q.open > 0:
                s.open = q.open
            s.cum_vol = max(s.cum_vol, q.volume)
            s.session_high = max(s.session_high, q.high, q.price)
            _, minute = et_parts(ts_ms)
            if minute < PM_START or minute < 570:
                s.pm_high = max(s.pm_high, q.high, q.price)
                s.pm_vol = max(s.pm_vol, q.volume)
                s.pm_last = q.price
            if s.vwap <= 0 and q.price > 0:
                s.vwap = q.price
            return

        vol_delta = max(0.0, q.volume - s.cum_vol)
        # Webull snapshots carry cumulative session HOD, NOT the current 1m bar's high.
        # Only feed q.high into the tick when it makes a genuinely new session high.
        is_new_session_high = s.session_high > 0 and q.high > s.session_high
        if vol_delta == 0 and q.price == s.last and not is_new_session_high:
            return
        tick_high = max(q.price, q.high) if is_new_session_high else q.price
        sec_start = (ts_ms // 1000) * 1000
        agg = {
            "ev": "A",
            "sym": sym,
            "v": vol_delta,
            "av": max(s.cum_vol, q.volume),
            "o": q.price,
            "c": q.price,
            "h": tick_high,
            "l": q.price,
            "s": sec_start,
            "e": sec_start + 1000,
        }
        if q.open > 0:
            agg["op"] = q.open
        self.engine.on_agg(agg)

    def _on_webull_stream_quote(self, sym: str, q: Quote) -> None:
        if self._loop is None:
            return
        try:
            self._loop.call_soon_threadsafe(self.apply_webull_quote, sym, q, True)
        except RuntimeError:
            pass

    def _top_m1_candidates(self, limit: int = WEBULL_M1_REFRESH_TOP) -> list[str]:
        """Prioritize currently viewed chart tickers + top momentum candidates in $1-$20."""
        viewed = [sub["sym"] for sub in self.clients.values() if sub.get("sym")]
        cfg = self.s.scan
        ranked = []
        for sym in self.wb_universe:
            s = self.engine.syms.get(sym)
            if not s or s.last <= 0:
                continue
            in_band = cfg.hod_min_price <= s.last <= cfg.hod_max_price
            chg = s.change_pct() or 0.0
            score = (10_000.0 if in_band else 0.0) + max(-50.0, chg) + (min(s.cum_vol, 5e7) / 1e6)
            ranked.append((score, sym))
        ranked.sort(reverse=True)
        out: list[str] = []
        seen: set[str] = set()
        for sym in viewed + [r[1] for r in ranked]:
            if sym not in seen:
                seen.add(sym)
                out.append(sym)
            if len(out) >= limit:
                break
        return out

    def _top_stream_candidates(self) -> list[str]:
        cap = max(0, min(self.s.stream_symbols, WebullStream.MAX))
        if not cap:
            return []
        cfg = self.s.scan
        candidates = []
        for sym in self.wb_universe:
            s = self.engine.syms.get(sym)
            if not s or not (cfg.hod_min_price <= s.last <= cfg.hod_max_price):
                continue
            candidates.append((s.change_pct() or 0.0, sym))
        candidates.sort(reverse=True)
        return [sym for _chg, sym in candidates[:cap]]

    # ---- Webull bootstrap & loops ----
    async def _discover_webull_universe(self, today: str, minute: int) -> list[str]:
        assert self.wb_rest is not None
        ranks = list(WEBULL_RANKS)
        if minute >= 960:
            ranks.append("AFTER_MARKET")
        found: list[str] = []
        seen: set[str] = set(self.wb_universe)
        for rank in ranks:
            try:
                syms = await asyncio.to_thread(self.wb_rest.movers, rank, 200)
            except Exception as e:  # noqa: BLE001
                log.warning("webull screener %s failed: %s", rank, e)
                continue
            for sym in syms:
                if sym not in seen:
                    seen.add(sym)
                    found.append(sym)
        if found:
            self.wb_universe.extend(found)
            # Keep universe bounded (oldest tickers drop out only above 1200)
            if len(self.wb_universe) > 1200:
                self.wb_universe = self.wb_universe[-1200:]
            types = {sym: "CS" for sym in found}
            self.engine.load_types({**{t: s.type for t, s in self.engine.syms.items() if s.type}, **types})
            self.ref_counts["types"] = len(self.wb_universe)
        return found

    async def _bootstrap_webull(self) -> None:
        self.phase = "connecting to Webull"
        self.wb_rest = WebullRest(self.s, cache_dir=self.s.cache_dir)
        date_str, minute = self.today()
        self.engine.trading_date = date_str
        self.loaded_date = date_str

        # 1. Discover active US stock movers from Webull screeners
        await self._discover_webull_universe(date_str, minute)
        if not self.wb_universe:
            self._stream_status = "error"
            self._stream_detail = "No tickers returned by Webull screeners"
        else:
            self.phase = f"loading {len(self.wb_universe)} quotes"
            try:
                quotes = await asyncio.to_thread(self.wb_rest.quotes, self.wb_universe, self.session_date())
            except PartialResult as e:
                quotes = e.got
                log.warning("webull initial snapshots partial: %s", e)
            floats_count = 0
            for sym, q in quotes.items():
                self.apply_webull_quote(sym, q, emit_alerts=False)
                if q.float_shares:
                    floats_count += 1
            self.ref_counts["floats"] = floats_count

            # 2. Load 20-day daily stats (cached to disk per day)
            self.phase = "loading 20-day daily stats"
            daily = await asyncio.to_thread(
                self.wb_rest.daily_stats, self.wb_universe, date_str, self.s.avg_volume_days
            )
            self.engine.load_daily(daily)
            self.ref_counts["daily"] = len(daily)

            # 3. Backfill 1-minute bars for top momentum candidates (VWAP + base boxes right away)
            top = self._top_m1_candidates()
            if top:
                self.phase = f"loading 1m bars ({len(top)} syms)"
                try:
                    m1 = await asyncio.to_thread(self.wb_rest.minute_bars, top, date_str, 600)
                except PartialResult as e:
                    m1 = e.got
                for sym, bars in m1.items():
                    self.engine.apply_backfill(sym, bars, emit_alerts=False)
                    self.backfill_seen.add(sym)

        # 4. Start MQTT live stream (best-effort; polling still covers full universe)
        if self.s.stream_symbols > 0:
            try:
                self.wb_stream = WebullStream(self.s, self.session_date, self._on_webull_stream_quote)
                self.wb_stream.set_symbols(self._top_stream_candidates())
                self.wb_stream.start()
                self._stream_status = "live"
            except Exception as e:  # noqa: BLE001
                log.warning("webull MQTT stream failed to start (polling active): %s", e)
                self.wb_stream = None
                self._stream_status = "polling"
                self._stream_detail = f"Stream unavailable; polling every {self.s.poll_seconds:g}s"
        else:
            self._stream_status = "polling"

        self.tasks.append(asyncio.create_task(self._webull_poll_loop()))
        self.tasks.append(asyncio.create_task(self._webull_m1_loop()))
        self.tasks.append(asyncio.create_task(self._webull_discover_loop()))
        self.tasks.append(asyncio.create_task(self._halts_poll_loop()))
        self.tasks.append(asyncio.create_task(self._tick_loop()))
        self.phase = "running"

    async def _webull_poll_loop(self) -> None:
        assert self.wb_rest is not None
        last_stream_sync = 0.0
        while True:
            _, minute = self.today()
            closed = minute < PM_START or minute >= AH_END or (
                datetime.fromtimestamp(self.now_ms() / 1000, tz=timezone.utc).astimezone(ET).weekday() >= 5
            )
            delay = 300.0 if closed else max(2.0, self.s.poll_seconds)
            await asyncio.sleep(delay)
            if not self.wb_universe:
                continue
            try:
                quotes = await asyncio.to_thread(self.wb_rest.quotes, self.wb_universe, self.session_date())
                self._stream_detail = ""
                if self.wb_stream is not None and self.wb_stream.connected:
                    self._stream_status = "live"
                else:
                    self._stream_status = "polling"
            except PartialResult as e:
                quotes = e.got
                self._stream_detail = f"Partial quote refresh: {str(e)[:120]}"
            except Exception as e:  # noqa: BLE001
                log.warning("webull poll failed: %s", e)
                self._stream_detail = f"Quote refresh error: {type(e).__name__}"
                continue

            for sym, q in quotes.items():
                self.apply_webull_quote(sym, q, emit_alerts=True)

            # Refresh stream symbol subscriptions every 30s
            now_mono = time.monotonic()
            if self.wb_stream is not None and now_mono - last_stream_sync >= 30.0:
                last_stream_sync = now_mono
                try:
                    self.wb_stream.set_symbols(self._top_stream_candidates())
                except Exception as e:  # noqa: BLE001
                    log.warning("webull stream resubscribe failed: %s", e)

    async def _webull_m1_loop(self) -> None:
        assert self.wb_rest is not None
        while True:
            await asyncio.sleep(60)
            date_str, minute = self.today()
            if minute < PM_START or minute >= AH_END:
                continue
            top = self._top_m1_candidates()
            if not top:
                continue
            try:
                m1 = await asyncio.to_thread(self.wb_rest.minute_bars, top, date_str, 600)
            except PartialResult as e:
                m1 = e.got
            except Exception as e:  # noqa: BLE001
                log.warning("webull M1 refresh failed: %s", e)
                continue
            for sym, bars in m1.items():
                self.engine.apply_backfill(sym, bars, emit_alerts=True)
                self.backfill_seen.add(sym)

    async def _webull_discover_loop(self) -> None:
        assert self.wb_rest is not None
        while True:
            await asyncio.sleep(60)
            date_str, minute = self.today()
            new_syms = await self._discover_webull_universe(date_str, minute)
            if new_syms:
                try:
                    daily = await asyncio.to_thread(
                        self.wb_rest.daily_stats, new_syms, date_str, self.s.avg_volume_days
                    )
                    self.engine.load_daily(daily)
                    self.ref_counts["daily"] = len(self.engine.syms)
                except Exception as e:  # noqa: BLE001
                    log.warning("webull new-symbol daily stats failed: %s", e)

    async def _halts_poll_loop(self) -> None:
        """Poll Nasdaq public trade halts RSS feed (free, all US exchanges)."""
        while True:
            try:
                items = await asyncio.to_thread(nasdaq_halts.fetch)
                today_str = self.today()[0]
                for item in items:
                    sym = item["symbol"].upper()
                    if sym not in self.engine.syms:
                        continue
                    halted_at = item.get("halted_at")
                    if halted_at is None or halted_at.strftime("%Y-%m-%d") != today_str:
                        continue
                    h_ms = int(halted_at.timestamp() * 1000)
                    h_key = (sym, "HALT", h_ms)
                    if h_key not in self.wb_seen_halts:
                        self.wb_seen_halts.add(h_key)
                        self.engine.on_luld({"ev": "LULD", "T": sym, "i": [17], "t": h_ms})
                    resume_at = item.get("resume_at")
                    if resume_at is not None and resume_at.strftime("%Y-%m-%d") == today_str:
                        r_ms = int(resume_at.timestamp() * 1000)
                        r_key = (sym, "RESUME", r_ms)
                        if r_key not in self.wb_seen_halts:
                            self.wb_seen_halts.add(r_key)
                            self.engine.on_luld({"ev": "LULD", "T": sym, "i": [18], "t": r_ms})
            except Exception as e:  # noqa: BLE001
                log.warning("nasdaq halts fetch failed: %s", e)
            await asyncio.sleep(20)

    # ---- Massive bootstrap & loops ----
    async def _bootstrap_massive(self) -> None:
        clock_url = os.environ.get("MASSIVE_CLOCK_URL")  # demo feed only
        if clock_url:
            async with httpx.AsyncClient() as c:
                sim_now = (await c.get(clock_url)).json()["now_ms"]
            self.clock_offset_ms = sim_now - int(time.time() * 1000)
            self.demo = True

        await self._load_reference()
        date_str, minute = self.today()
        mid_session = PM_START < minute < AH_END
        self.phase = "loading snapshot"
        try:
            rows = await self.rest.snapshot()
        except httpx.HTTPError as e:
            log.warning("snapshot failed: %s", e)
            rows = []
        self.engine.trading_date = self.engine.trading_date or date_str
        pending = self.engine.load_snapshot(rows, needs_backfill=mid_session)

        self.tasks.append(asyncio.create_task(self.stream.run()))
        self.tasks.append(asyncio.create_task(self._tick_loop()))
        for _ in range(self.s.backfill_concurrency):
            self.tasks.append(asyncio.create_task(self._backfill_worker()))

        cfg = self.s.scan

        def wanted(t: str) -> bool:
            s = self.engine.syms[t]
            chg = s.change_pct() or 0
            return self.engine._type_ok(s) and (s.avg_vol >= cfg.pmh_min_avg_volume or chg >= 3)

        first = sorted(
            (t for t in pending if wanted(t)),
            key=lambda t: -(self.engine.syms[t].change_pct() or 0),
        )
        for t in first:
            self._queue_backfill(t)
        self.phase = "running"

    async def _load_reference(self) -> None:
        date_str, _ = self.today()
        self.phase = "loading reference data"
        types = await self.rest.ticker_types(date_str)
        self.engine.load_types(types)
        try:
            floats = await self.rest.floats(date_str)
        except Exception as e:  # noqa: BLE001 - experimental endpoint must not block bootstrap
            log.warning("float data unavailable: %s", e)
            floats = {}
        self.engine.load_floats(floats)
        daily = await self.rest.daily_stats(date_str, self.s.avg_volume_days)
        self.engine.load_daily(daily)
        self.ref_counts = {"types": len(types), "floats": len(floats), "daily": len(daily)}
        self.loaded_date = date_str

    def _queue_backfill(self, ticker: str) -> None:
        if ticker not in self.backfill_seen:
            self.backfill_seen.add(ticker)
            self.backfill_q.put_nowait(ticker)

    async def ensure_backfill(self, ticker: str) -> None:
        sym = ticker.strip().upper()
        if not sym or not self.engine.trading_date:
            return
        s = self.engine.syms.get(sym)
        if s is not None and s.bars and s.ready:
            return

        if self.provider == "webull" and self.wb_rest is not None:
            if sym not in self.wb_universe:
                self.wb_universe.append(sym)
            try:
                quotes = await asyncio.to_thread(self.wb_rest.quotes, [sym], self.session_date())
                if sym in quotes:
                    self.apply_webull_quote(sym, quotes[sym], emit_alerts=False)
                daily = await asyncio.to_thread(
                    self.wb_rest.daily_stats, [sym], self.engine.trading_date, self.s.avg_volume_days
                )
                if daily:
                    self.engine.load_daily(daily)
                m1 = await asyncio.to_thread(self.wb_rest.minute_bars, [sym], self.engine.trading_date, 600)
                if sym in m1:
                    self.engine.apply_backfill(sym, m1[sym], emit_alerts=False)
                    self.backfill_seen.add(sym)
            except Exception as e:  # noqa: BLE001
                log.warning("webull on-demand backfill %s failed: %s", sym, e)
            return

        if not self.s.api_key:
            return
        if sym in self.backfill_seen and (s is None or s.bars):
            return
        try:
            bars = await self.rest.minute_bars(sym, self.engine.trading_date)
            if bars:
                self.engine.apply_backfill(sym, bars)
                self.backfill_seen.add(sym)
        except Exception as e:  # noqa: BLE001
            log.warning("on-demand backfill %s failed: %s", sym, e)

    async def _backfill_worker(self) -> None:
        while True:
            t = await self.backfill_q.get()
            try:
                bars = await self.rest.minute_bars(t, self.engine.trading_date)
                self.engine.apply_backfill(t, bars)
            except Exception as e:  # noqa: BLE001
                log.warning("backfill %s failed: %s", t, e)
                self.backfill_seen.discard(t)
            finally:
                self.backfill_q.task_done()

    async def _tick_loop(self) -> None:
        while True:
            await asyncio.sleep(1)
            self.engine.tick(self.now_ms())
            while self.engine.want_backfill and self.provider == "massive":
                self._queue_backfill(self.engine.want_backfill.pop())
            date_str, minute = self.today()
            if date_str != self.loaded_date and minute >= PM_START - 10:
                self.backfill_seen.clear()
                self.wb_seen_halts.clear()
                if self.provider == "massive":
                    await self._supervise(self._load_reference(), "daily reload")
                    if self.phase != "error":
                        self.phase = "running"
                else:
                    self.loaded_date = date_str
                    self.engine.trading_date = date_str

    # ---- push to browsers ----
    def _on_alert(self, alert: dict) -> None:
        self.pending[alert["id"]] = alert

    def status(self) -> dict:
        date_str, minute = self.today()
        session = (
            "closed"
            if minute < PM_START or minute >= AH_END
            else "pre-market"
            if minute < 570
            else "regular"
            if minute < 960
            else "after-hours"
        )
        if datetime.fromtimestamp(self.now_ms() / 1000, tz=timezone.utc).astimezone(ET).weekday() >= 5:
            session = "closed"

        provider_label = "Demo" if self.demo else ("Webull" if self.provider == "webull" else "Massive")
        if self.provider == "webull":
            st = (
                "live"
                if (self.wb_stream is not None and self.wb_stream.connected)
                else self._stream_status
            )
            detail = self._stream_detail or (self.wb_stream.error if self.wb_stream else "")
            delayed = 0
        else:
            st = self.stream.status
            detail = self.stream.detail
            delayed = self.s.delay_minutes if (self.s.delayed and not self.demo) else 0

        return {
            "provider": provider_label,
            "phase": self.phase,
            "error": self.error,
            "stream": st,
            "stream_detail": detail,
            "session": session,
            "date": date_str,
            "now": self.now_ms(),
            "aggs": self.engine.stats["aggs"],
            "symbols": len(self.engine.syms),
            "backfill_left": self.backfill_q.qsize(),
            "ref": self.ref_counts,
            "demo": self.demo,
            "delayed": delayed,
        }

    def tables(self) -> dict:
        return {
            "setups": self.engine.active_setups(),
            "pm_movers": self.engine.pm_movers(),
            "rvol_movers": self.engine.rvol_movers(),
            "near_high_vwap": self.engine.near_high_vwap(),
            "gappers": self.engine.gappers(),
        }

    def init_payload(self) -> dict:
        t = self.tables()
        return {
            "type": "init",
            "alerts": {k: list(v) for k, v in self.engine.alerts.items()},
            "tables": t,
            "gappers": t["gappers"],
            "status": self.status(),
            "settings": asdict(self.s.scan),
        }

    async def _broadcast(self, payload: dict) -> None:
        if not self.clients:
            return
        text = json.dumps(payload)
        dead = []
        for ws in list(self.clients):
            try:
                await ws.send_text(text)
            except Exception:  # noqa: BLE001
                dead.append(ws)
        for ws in dead:
            self.clients.pop(ws, None)

    async def _send_chart_updates(self) -> None:
        dead = []
        for ws, sub in list(self.clients.items()):
            sym = sub.get("sym")
            if not sym:
                continue
            tf = sub.get("tf", 1)
            risk = sub.get("risk", self.s.scan.default_risk_budget)
            payload = {
                "type": "chart_update",
                "chart": self.engine.chart_payload(sym, tf=tf, risk_budget=risk),
            }
            try:
                await ws.send_text(json.dumps(payload))
            except Exception:  # noqa: BLE001
                dead.append(ws)
        for ws in dead:
            self.clients.pop(ws, None)

    async def _push_loop(self) -> None:
        n = 0
        while True:
            await asyncio.sleep(0.35)
            n += 1
            if self.pending:
                items, self.pending = list(self.pending.values()), {}
                await self._broadcast({"type": "alerts", "items": items})
            if n % 3 == 0:
                await self._send_chart_updates()
            if n % 6 == 0:
                t = self.tables()
                await self._broadcast({
                    "type": "tables",
                    "tables": t,
                    "gappers": t["gappers"],
                    "status": self.status(),
                })


settings = Settings()
scanner = Scanner(settings)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await scanner.start()
    yield
    await scanner.stop()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None)


# ---- login (only when APP_PASSWORD is set) ----
def _token() -> str:
    secret_part = settings.webull_app_key or settings.api_key
    key = hashlib.sha256(("scanner|" + settings.app_password + "|" + secret_part).encode()).digest()
    return hmac.new(key, b"session-v1", "sha256").hexdigest()


def _authed(cookies) -> bool:
    if not settings.app_password:
        return True
    return hmac.compare_digest(cookies.get(COOKIE, ""), _token())


@app.middleware("http")
async def auth_gate(request: Request, call_next):
    if request.url.path in ("/login", "/healthz") or _authed(request.cookies):
        return await call_next(request)
    if request.url.path.startswith("/api/"):
        return JSONResponse({"error": "not signed in"}, status_code=401)
    return RedirectResponse("/login", status_code=303)


LOGIN_HTML = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>Small Float Momentum - sign in</title>
<style>body{background:#07101c;color:#e6edf7;font:15px system-ui;display:grid;place-items:center;height:100vh;margin:0}
form{background:#0c1726;padding:28px;border-radius:10px;border:1px solid #1c2c42;width:280px}
input,button{width:100%;box-sizing:border-box;padding:10px;margin-top:10px;border-radius:6px;border:1px solid #263852;background:#07101c;color:inherit;font:inherit}
button{background:#22d3ee;color:#05101c;border:0;font-weight:700;cursor:pointer}.e{color:#ff8080;font-size:13px;margin-top:10px}</style>
<form method=post><b>Small Float Momentum</b><input type=password name=password placeholder=Password autofocus>
<button>Sign in</button>__ERR__</form>"""


@app.get("/login")
async def login_page():
    return HTMLResponse(LOGIN_HTML.replace("__ERR__", ""))


@app.post("/login")
async def login(password: str = Form("")):
    if settings.app_password and hmac.compare_digest(password, settings.app_password):
        resp = RedirectResponse("/", status_code=303)
        resp.set_cookie(COOKIE, _token(), httponly=True, samesite="lax", max_age=30 * 86400)
        return resp
    await asyncio.sleep(1)
    return HTMLResponse(
        LOGIN_HTML.replace("__ERR__", "<div class=e>Wrong password</div>"),
        status_code=401,
    )


# ---- pages / api ----
@app.get("/")
async def index():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})


@app.get("/static/lightweight-charts.js")
async def lightweight_charts_js():
    return FileResponse(
        STATIC / "lightweight-charts.js",
        media_type="application/javascript",
        headers={"Cache-Control": "public, max-age=86400"},
    )


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.get("/api/state")
async def state():
    return scanner.init_payload()


@app.get("/api/chart/{ticker}")
async def chart(
    ticker: str,
    tf: int = Query(1, ge=1, le=5),
    risk: Optional[float] = Query(None, ge=1.0, le=1_000_000.0),
):
    await scanner.ensure_backfill(ticker)
    return scanner.engine.chart_payload(ticker, tf=tf, risk_budget=risk)


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    if not _authed(ws.cookies):
        await ws.close(code=4401)
        return
    await ws.accept()
    scanner.clients[ws] = {"sym": None, "tf": 1, "risk": settings.scan.default_risk_budget}
    await ws.send_text(json.dumps(scanner.init_payload()))
    try:
        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            if msg.get("action") == "subscribe_chart":
                sym = str(msg.get("sym") or "").strip().upper() or None
                tf = int(msg.get("tf") or 1)
                if tf not in (1, 2, 5):
                    tf = 1
                risk = float(msg.get("risk") or settings.scan.default_risk_budget)
                scanner.clients[ws] = {"sym": sym, "tf": tf, "risk": risk}
                if sym:
                    await scanner.ensure_backfill(sym)
                    payload = {
                        "type": "chart_update",
                        "chart": scanner.engine.chart_payload(sym, tf=tf, risk_budget=risk),
                    }
                    await ws.send_text(json.dumps(payload))
    except WebSocketDisconnect:
        pass
    finally:
        scanner.clients.pop(ws, None)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    uvicorn.run(app, host=settings.host, port=settings.port, log_level="warning")


if __name__ == "__main__":
    main()
