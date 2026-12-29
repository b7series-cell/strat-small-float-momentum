"""Webull OpenAPI market data client & MQTT stream.

Market data ONLY — never add order or account calls here.
Never log or print app keys, secrets, tokens, or signatures.

Limits (https://developer.webull.com/apis/docs/rate-limits):
  - 300 req / 60s per endpoint per App Key (shared by every app on the key).
  - Snapshots: max 100 symbols/request. Bars: max 20 symbols/request.
  - MQTT streaming: max 5 connections per key, max 100 tickers per connection.
"""
from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from .config import Settings
from .engine import AH_END, ET, PM_START, et_parts

log = logging.getLogger("scanner.webull")

SNAPSHOT_MAX = 100
BARS_MAX = 20
CATEGORY = {"STOCK": "US_STOCK", "ETF": "US_ETF"}


def _quiet_sdk(api_client=None) -> None:
    """Prevent Webull SDK from logging request headers (key/token/signature) to stdout or files."""
    if api_client is not None:
        api_client._stream_logger_set = api_client._file_logger_set = True
    for name in (
        "webull",
        "webull.core",
        "webull.data",
        "webull.core.client",
        "webull.core.http.response",
    ):
        lg = logging.getLogger(name)
        lg.handlers = [logging.NullHandler()]
        lg.propagate = False


class WebullError(RuntimeError):
    def __init__(self, status: int, text: str = ""):
        super().__init__(f"Webull returned HTTP {status}: {text[:200]}")
        self.status = status


class PartialResult(RuntimeError):
    """Some requests in a batch failed. `got` holds what succeeded."""

    def __init__(self, got: dict, errors: list[Exception]):
        super().__init__(f"some requests failed, kept the rest: {str(errors[0])[:200]}")
        self.got = got


class RateLimiter:
    def __init__(self, calls: int, per: float = 60.0):
        self.calls = max(1, calls)
        self.per = per
        self.times: deque[float] = deque()
        self.lock = threading.Lock()

    def wait(self) -> None:
        with self.lock:
            while True:
                now = time.monotonic()
                while self.times and now - self.times[0] >= self.per:
                    self.times.popleft()
                if len(self.times) < self.calls:
                    self.times.append(now)
                    return
                time.sleep(self.per - (now - self.times[0]) + 0.01)


@dataclass
class Quote:
    price: float
    prev_close: float
    open: float
    high: float
    volume: float
    float_shares: Optional[float] = None
    ts_ms: int = 0


def _num(x: Any) -> float:
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def parse_time(x: Any) -> datetime:
    if isinstance(x, (int, float)) or str(x).isdigit():
        val = int(x)
        if val > 10**14:
            val //= 10**6
        elif val < 10**11:
            val *= 1000
        return datetime.fromtimestamp(val / 1000.0, tz=timezone.utc)
    t = datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def parse_bars(payload: Any) -> dict[str, list[dict]]:
    groups = payload if isinstance(payload, list) else (payload or {}).get("result") or []
    return {g["symbol"]: g.get("result") or [] for g in groups if isinstance(g, dict) and g.get("symbol")}


def rows_of(payload: Any) -> list[dict]:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for k in ("data", "result", "list", "items", "rows"):
            if isinstance(payload.get(k), list):
                return payload[k]
    return []


def _day(ms: Any) -> Optional[date]:
    return parse_time(ms).astimezone(ET).date() if ms else None


def quote_from_snapshot(r: dict, session: date, fallback_ms: int = 0) -> Optional[Quote]:
    """Build a Quote from a Webull REST or streamed snapshot, dropping stale prior-day fields."""
    reg_ms = r.get("last_trade_time")
    ext_ms = r.get("extend_hour_last_trade_time")
    reg_today = _day(reg_ms) == session
    ext_today = _day(ext_ms) == session

    if reg_today:
        prev = _num(r.get("pre_close"))
    else:
        prev = _num(r.get("close")) or _num(r.get("price")) or _num(r.get("pre_close"))

    price = _num(r.get("price")) if reg_today else prev
    high = _num(r.get("high")) if reg_today else 0.0
    volume = _num(r.get("volume")) if reg_today else 0.0
    ts_ms = int(parse_time(reg_ms).timestamp() * 1000) if reg_today and reg_ms else 0

    if ext_today:
        ext_price = _num(r.get("extend_hour_last_price"))
        ext_ts = int(parse_time(ext_ms).timestamp() * 1000) if ext_ms else 0
        if ext_price > 0 and (not reg_today or ext_ts >= ts_ms):
            price = ext_price
            ts_ms = ext_ts
        high = max(high, _num(r.get("extend_hour_high")))
        volume += _num(r.get("extend_hour_volume"))

    if price <= 0:
        return None
    if not ts_ms:
        ts_ms = fallback_ms or int(time.time() * 1000)

    return Quote(
        price=price,
        prev_close=prev,
        open=_num(r.get("open")) if reg_today else 0.0,
        high=max(high, price),
        volume=volume,
        float_shares=_num(r.get("out_standing_shares")) or None,
        ts_ms=ts_ms,
    )


def stream_row(q: Any) -> dict:
    """Adapt Webull SDK SnapshotResult to REST snapshot shape (pushed close equals open, so omit it)."""
    f = lambda v: None if v is None else float(v)
    return {
        "price": f(getattr(q, "price", None)),
        "open": f(getattr(q, "open", None)),
        "high": f(getattr(q, "high", None)),
        "volume": f(getattr(q, "volume", None)),
        "pre_close": f(getattr(q, "pre_close", None)),
        "last_trade_time": getattr(q, "last_trade_time", None),
        "extend_hour_last_price": f(getattr(q, "ext_price", None)),
        "extend_hour_high": f(getattr(q, "ext_high", None)),
        "extend_hour_volume": f(getattr(q, "ext_volume", None)),
        "extend_hour_last_trade_time": getattr(q, "ext_trade_time", None),
    }


class WebullRest:
    def __init__(self, s: Settings, api: Any = None, screener: Any = None, cache_dir: Optional[Path] = None):
        if api is None:
            if not s.webull_app_key or not s.webull_app_secret:
                raise RuntimeError(
                    "Add WEBULL_APP_KEY and WEBULL_APP_SECRET to .env "
                    "(or ensure C:\\Claude\\webull_test\\.env exists)."
                )
            from webull.core.client import ApiClient
            from webull.data.data_client import DataClient

            client = ApiClient(
                s.webull_app_key, s.webull_app_secret, s.webull_region,
                timeout=10, connect_timeout=10,
            )
            client.add_endpoint(s.webull_region, s.webull_endpoint)
            client.set_token_dir(s.webull_token_dir)
            _quiet_sdk(client)
            dc = DataClient(client)
            api, screener = dc.market_data, dc.screener

        self.api = api
        self.screener = screener
        self.settings = s
        self.cache = Path(cache_dir or s.cache_dir)
        self.cache.mkdir(parents=True, exist_ok=True)
        self.snap_limit = RateLimiter(s.snapshot_calls_per_min)
        self.bars_limit = RateLimiter(s.bars_calls_per_min)
        self.screen_limit = RateLimiter(30)
        self.rejected: set[str] = set()
        self.kinds: dict[str, str] = {}

    def _cache_read(self, name: str):
        p = self.cache / name
        if p.exists():
            try:
                return json.loads(p.read_text(encoding="utf-8"))
            except ValueError:
                return None
        return None

    def _cache_write(self, name: str, data: Any) -> None:
        (self.cache / name).write_text(json.dumps(data), encoding="utf-8")

    def _request(self, limiter: RateLimiter, call: Callable[[], Any]) -> Any:
        attempt = 0
        while True:
            limiter.wait()
            try:
                res = call()
                status = getattr(res, "status_code", 200)
                text = str(getattr(res, "text", ""))
            except Exception as e:
                status = int(getattr(e, "http_status", 0) or 0)
                text = str(getattr(e, "error_msg", "") or e)
                if not status:  # timeout or dropped socket: retry once
                    if attempt:
                        raise
                    attempt += 1
                    continue
            if status == 200:
                return res.json()
            if (status == 429 or status >= 500) and attempt < 3:
                time.sleep(2**attempt)
                attempt += 1
                continue
            raise WebullError(status, text)

    def _fetch(
        self,
        symbols: list[str],
        size: int,
        one: Callable[[list[str], str], dict],
    ) -> dict:
        out: dict = {}
        errors: list[Exception] = []

        def run(chunk: list[str], kind: str, swapped: bool = False) -> None:
            try:
                out.update(one(chunk, CATEGORY[kind]))
            except WebullError as e:
                if e.status != 417:
                    raise
                if len(chunk) > 1:
                    mid = len(chunk) // 2
                    run(chunk[:mid], kind)
                    run(chunk[mid:], kind)
                elif not swapped:
                    other = "ETF" if kind == "STOCK" else "STOCK"
                    run(chunk, other, True)
                    if chunk[0] not in self.rejected:
                        self.kinds[chunk[0]] = other
                else:
                    log.warning("Webull does not accept %s, skipping it", chunk[0])
                    self.rejected.add(chunk[0])

        for kind in CATEGORY:
            group = [
                x for x in symbols
                if self.kinds.get(x, "STOCK") == kind and x not in self.rejected
            ]
            for i in range(0, len(group), size):
                try:
                    run(group[i : i + size], kind)
                except Exception as e:  # noqa: BLE001
                    errors.append(e)
                    if len(errors) == 2:
                        break
            if len(errors) == 2:
                break

        if errors:
            if not out:
                raise errors[0]
            raise PartialResult(out, errors)
        return out

    def movers(self, rank: str, size: int = 200) -> list[str]:
        if rank == "ACTIVE":
            call = lambda: self.screener.get_most_active("US_STOCK", page_size=size)
        else:
            call = lambda: self.screener.get_gainers_losers(
                rank, "US_STOCK", "CHANGE_RATIO", page_size=size, direction="DESC"
            )
        rows = rows_of(self._request(self.screen_limit, call))
        return [str(r["symbol"]).upper() for r in rows if r.get("symbol")]

    def quotes(self, symbols: list[str], session: date) -> dict[str, Quote]:
        def one(chunk: list[str], cat: str) -> dict[str, Quote]:
            rows = self._request(
                self.snap_limit,
                lambda: self.api.get_snapshot(",".join(chunk), cat, extend_hour_required=True),
            )
            got: dict[str, Quote] = {}
            for r in rows_of(rows):
                sym = r.get("symbol")
                if not sym:
                    continue
                q = quote_from_snapshot(r, session)
                if q:
                    got[str(sym).upper()] = q
            return got

        return self._fetch(symbols, SNAPSHOT_MAX, one)

    def daily_stats(self, symbols: list[str], today: str, sessions: int = 20) -> dict[str, dict]:
        """Compute `{avg_vol, prev_close, prev_high}` from completed prior daily bars, cached per day."""
        cache_name = f"webull_daily_{today}.json"
        cached: dict[str, dict] = self._cache_read(cache_name) or {}
        todo = [s for s in symbols if s not in cached and s not in self.rejected]
        if not todo:
            return {s: cached[s] for s in symbols if s in cached}

        today_date = date.fromisoformat(today)

        def one(chunk: list[str], cat: str) -> dict[str, dict]:
            data = self._request(
                self.bars_limit,
                lambda: self.api.get_batch_history_bar(chunk, cat, "D", count=sessions + 2),
            )
            out: dict[str, dict] = {}
            for sym, raw_bars in parse_bars(data).items():
                done = []
                for b in raw_bars:
                    t_raw = b.get("time")
                    if not t_raw:
                        continue
                    b_date = parse_time(t_raw).astimezone(ET).date()
                    if b_date >= today_date:
                        continue
                    done.append((b_date, _num(b.get("close")), _num(b.get("high")), _num(b.get("volume"))))
                if not done:
                    continue
                done.sort(key=lambda x: x[0])
                recent = done[-sessions:]
                last_d, prev_c, prev_h, _ = recent[-1]
                avg_v = sum(x[3] for x in recent) / len(recent)
                out[sym.upper()] = {
                    "prev_close": prev_c,
                    "prev_high": prev_h,
                    "avg_vol": avg_v,
                }
            return out

        fetched: dict[str, dict] = {}
        try:
            fetched = self._fetch(todo, BARS_MAX, one)
        except PartialResult as e:
            fetched = e.got
            log.warning("webull daily_stats partial result: %s", e)

        if fetched:
            cached.update(fetched)
            self._cache_write(cache_name, cached)
        return {s: cached[s] for s in symbols if s in cached}

    def minute_bars(self, symbols: list[str], today: str, count: int = 600) -> dict[str, list[dict]]:
        """Batch 1-minute bars (extended hours included), filtered to `today` (04:00-20:00 ET)."""

        def one(chunk: list[str], cat: str) -> dict[str, list[dict]]:
            data = self._request(
                self.bars_limit,
                lambda: self.api.get_batch_history_bar(
                    chunk, cat, "M1", count=count, trading_sessions="PRE,RTH,ATH"
                ),
            )
            out: dict[str, list[dict]] = {}
            for sym, raw_bars in parse_bars(data).items():
                bars: list[dict] = []
                for b in raw_bars:
                    t_raw = b.get("time")
                    if not t_raw:
                        continue
                    ts_ms = int(parse_time(t_raw).timestamp() * 1000)
                    ts_min = (ts_ms // 60_000) * 60_000
                    d_str, m = et_parts(ts_min)
                    if d_str != today or m < PM_START or m >= AH_END:
                        continue
                    o = _num(b.get("open"))
                    h = _num(b.get("high"))
                    l = _num(b.get("low"))
                    c = _num(b.get("close"))
                    v = _num(b.get("volume"))
                    if c <= 0:
                        continue
                    bars.append({
                        "t": ts_min,
                        "o": o or c,
                        "h": max(h, o or c, c),
                        "l": min(l, o or c, c) if l > 0 else min(o or c, c),
                        "c": c,
                        "v": v,
                    })
                bars.sort(key=lambda x: x["t"])
                if bars:
                    out[sym.upper()] = bars
            return out

        return self._fetch(symbols, BARS_MAX, one)


class WebullStream:
    """MQTT pushed snapshots (~0.3s cadence on trade) for top momentum tickers."""

    BATCH = 100
    MAX = 100

    def __init__(
        self,
        s: Settings,
        session_fn: Callable[[], date],
        on_quote: Callable[[str, Quote], None],
        client: Any = None,
    ):
        self.session_fn = session_fn
        self.on_quote = on_quote
        self.limit = min(max(0, s.stream_symbols), self.MAX)
        self.symbols: set[str] = set()
        self.connected = False
        self.messages = 0
        self.error = ""
        self._lock = threading.Lock()
        if client is None:
            from webull.data.data_streaming_client import DataStreamingClient

            client = DataStreamingClient(
                s.webull_app_key,
                s.webull_app_secret,
                s.webull_region,
                f"sfm-{uuid.uuid4().hex[:12]}",
                http_host=s.webull_endpoint,
                mqtt_host=s.webull_stream_host,
            )
            client.set_token_dir(s.webull_token_dir)
            _quiet_sdk(client.api_client)
        self.c = client
        self.c.on_connect_success = self._connected
        self.c.on_quotes_message = self._message
        self.c.on_disconnect = self._disconnected

    def start(self) -> None:
        self.c._init_logger = lambda *a, **k: None
        self.c.connect_and_loop_start(logger_enable=False)

    def alive(self) -> bool:
        t = getattr(self.c, "_thread", None)
        return t is not None and t.is_alive()

    def stop(self) -> None:
        self.connected = False
        for m in ("disconnect", "loop_stop"):
            try:
                getattr(self.c, m)()
            except Exception:  # noqa: BLE001
                pass

    def _connected(self, *_args) -> None:
        self.connected = True
        with self._lock:
            syms, self.symbols = sorted(self.symbols), set()
        self.set_symbols(syms)

    def _disconnected(self, *_args) -> None:
        self.connected = False

    def _message(self, _client, _topic, q) -> None:
        if not hasattr(q, "price") or not hasattr(q, "basic"):
            return
        self.messages += 1
        try:
            quote = quote_from_snapshot(stream_row(q), self.session_fn())
            if quote:
                self.on_quote(str(q.basic.symbol).upper(), quote)
        except Exception as e:  # noqa: BLE001
            log.warning("webull stream message failed: %s", e)

    def set_symbols(self, want) -> None:
        if not self.connected:
            with self._lock:
                self.symbols = set(list(want)[: self.limit])
            return
        target = list(want)[: self.limit]
        with self._lock:
            add = sorted(set(target) - self.symbols)
            drop = sorted(self.symbols - set(target))
        from webull.data.common.subscribe_type import SubscribeType

        for i in range(0, len(drop), self.BATCH):
            batch = drop[i : i + self.BATCH]
            self._call(lambda b=batch: self.c.unsubscribe(b, "US_STOCK", [SubscribeType.SNAPSHOT.name]), remove=batch)
        for i in range(0, len(add), self.BATCH):
            batch = add[i : i + self.BATCH]
            self._call(lambda b=batch: self.c.subscribe(b, "US_STOCK", [SubscribeType.SNAPSHOT.name]), add=batch)

    def _call(self, fn: Callable[[], Any], add=(), remove=()) -> None:
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            self.error = (
                "Webull stream cap reached" if "TOO_MANY_SYMBOLS" in str(e)
                else "Webull stream refused some tickers"
            )
            log.warning("webull stream subscribe failed: %s", str(e)[:200])
            return
        with self._lock:
            self.symbols |= set(add)
            self.symbols -= set(remove)
        self.error = ""
