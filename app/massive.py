"""Massive (formerly Polygon.io) client: REST for reference data, WebSocket for the live stream.

Docs: https://massive.com/docs  (index for tools: https://massive.com/docs/llms.txt)
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable, Optional

import httpx
import websockets

from .engine import ET

log = logging.getLogger("massive")


class MassiveRest:
    def __init__(self, api_key: str, base_url: str, cache_dir: Path):
        self.base = base_url.rstrip("/")
        self.cache = cache_dir
        self.cache.mkdir(parents=True, exist_ok=True)
        self.http = httpx.AsyncClient(
            headers={"Authorization": f"Bearer {api_key}"}, timeout=60.0,
            limits=httpx.Limits(max_connections=40),
        )

    async def close(self) -> None:
        await self.http.aclose()

    async def _get(self, url: str, params: Optional[dict] = None) -> dict:
        if not url.startswith("http"):
            url = self.base + url
        for attempt in range(4):
            try:
                r = await self.http.get(url, params=params)
                if r.status_code == 429 or r.status_code >= 500:
                    raise httpx.HTTPStatusError("retryable", request=r.request, response=r)
                r.raise_for_status()
                return r.json()
            except (httpx.TransportError, httpx.HTTPStatusError) as e:
                status = getattr(getattr(e, "response", None), "status_code", None)
                if status is not None and status < 500 and status != 429:
                    raise
                if attempt == 3:
                    raise
                await asyncio.sleep(1.5 * (attempt + 1))
        return {}

    async def _paged(self, url: str, params: dict) -> list[dict]:
        out: list[dict] = []
        data = await self._get(url, params)
        while True:
            out.extend(data.get("results") or [])
            nxt = data.get("next_url")
            if not nxt:
                return out
            data = await self._get(nxt)

    def _cache_read(self, name: str):
        p = self.cache / name
        if p.exists():
            try:
                return json.loads(p.read_text(encoding="utf-8"))
            except ValueError:
                return None
        return None

    def _cache_write(self, name: str, data) -> None:
        (self.cache / name).write_text(json.dumps(data), encoding="utf-8")

    # ---- reference -------------------------------------------------------
    async def ticker_types(self, today: str) -> dict[str, str]:
        name = f"types_{today}.json"
        cached = self._cache_read(name)
        if cached:
            return cached
        rows = await self._paged(
            "/v3/reference/tickers",
            {"market": "stocks", "active": "true", "limit": 1000},
        )
        out = {r["ticker"]: r.get("type", "") for r in rows if r.get("ticker")}
        if out:
            self._cache_write(name, out)
        return out

    async def floats(self, today: str) -> dict[str, float]:
        name = f"float_{today}.json"
        cached = self._cache_read(name)
        if cached:
            return cached
        rows = await self._paged("/stocks/vX/float", {"limit": 5000})
        latest: dict[str, tuple[str, float]] = {}
        for r in rows:
            ticker = r.get("ticker")
            free_float = r.get("free_float")
            if not ticker or not free_float:
                continue
            eff = str(r.get("effective_date") or "")
            prev = latest.get(ticker)
            if prev is None or eff >= prev[0]:
                latest[ticker] = (eff, float(free_float))
        out = {t: val for t, (_eff, val) in latest.items()}
        if out:
            self._cache_write(name, out)
        return out

    async def grouped_daily(self, day: str) -> dict[str, list]:
        """ticker -> [volume, high, close] for one completed session ({} on a non-trading day)."""
        name = f"daily_{day}.json"
        cached = self._cache_read(name)
        if cached is not None:
            return cached
        data = await self._get(
            f"/v2/aggs/grouped/locale/us/market/stocks/{day}", {"adjusted": "true"}
        )
        out = {
            r["T"]: [r.get("v", 0), r.get("h", 0), r.get("c", 0)]
            for r in data.get("results") or []
            if r.get("T")
        }
        if day < datetime.now(ET).strftime("%Y-%m-%d"):
            self._cache_write(name, out)
        return out

    async def daily_stats(self, today: str, sessions: int) -> dict[str, dict]:
        """Average volume over the last N completed sessions, plus prior session close & high."""
        d = date.fromisoformat(today)
        days: list[dict] = []
        tries = 0
        while len(days) < sessions and tries < sessions * 2 + 10:
            d -= timedelta(days=1)
            tries += 1
            if d.weekday() >= 5:
                continue
            g = await self.grouped_daily(d.isoformat())
            if g:
                days.append(g)
        out: dict[str, dict] = {}
        if not days:
            return out
        for t, (v, h, c) in days[0].items():
            out[t] = {"prev_close": c, "prev_high": h, "vols": [v]}
        for g in days[1:]:
            for t, (v, _h, _c) in g.items():
                if t in out:
                    out[t]["vols"].append(v)
        for t, o in out.items():
            vols = o.pop("vols")
            o["avg_vol"] = sum(vols) / len(vols)
        return out

    async def snapshot(self) -> list[dict]:
        data = await self._get("/v2/snapshot/locale/us/markets/stocks/tickers")
        return data.get("tickers") or []

    async def minute_bars(self, ticker: str, day: str) -> list[dict]:
        data = await self._get(
            f"/v2/aggs/ticker/{ticker}/range/1/minute/{day}/{day}",
            {"adjusted": "false", "sort": "asc", "limit": 50000},
        )
        return data.get("results") or []


class MassiveStream:
    """Whole-market stream: per-second aggregates (A.*) and LULD halts (LULD.*)."""

    def __init__(
        self,
        api_key: str,
        url: str,
        on_agg: Callable[[dict], None],
        on_luld: Callable[[dict], None],
        halts: bool = True,
    ):
        self.api_key = api_key
        self.url = url
        self.on_agg = on_agg
        self.on_luld = on_luld
        self.halts = halts  # LULD halt feed is not part of delayed plans
        self.status = "starting"
        self.detail = ""
        self.last_msg_ms = 0

    async def run(self) -> None:
        backoff = 1
        while True:
            try:
                await self._session()
                backoff = 1
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - keep the stream alive
                self.status = "disconnected"
                self.detail = f"{type(e).__name__}: {e}"
                log.warning("stream dropped: %s", self.detail)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

    async def _session(self) -> None:
        self.status = "connecting"
        async with websockets.connect(self.url, max_size=None, ping_interval=20) as ws:
            await ws.send(json.dumps({"action": "auth", "params": self.api_key}))
            async for raw in ws:
                for m in json.loads(raw):
                    ev = m.get("ev")
                    if ev == "A":
                        self.on_agg(m)
                    elif ev == "LULD":
                        self.on_luld(m)
                    elif ev == "status":
                        await self._on_status(ws, m)
                self.last_msg_ms = int(datetime.now().timestamp() * 1000)

    async def _on_status(self, ws, m: dict) -> None:
        st, msg = m.get("status"), m.get("message", "")
        log.info("stream status: %s %s", st, msg)
        if st == "auth_success":
            await ws.send(json.dumps({"action": "subscribe", "params": "A.*"}))
            if self.halts:
                await ws.send(json.dumps({"action": "subscribe", "params": "LULD.*"}))
            self.status, self.detail = "live", ""
        elif st in ("auth_failed", "auth_timeout"):
            self.status, self.detail = "auth failed", msg
            raise RuntimeError(f"auth failed: {msg}")
        elif st == "error":
            self.detail = msg
        elif st == "max_connections":
            self.status, self.detail = "disconnected", msg
            raise RuntimeError(msg)
