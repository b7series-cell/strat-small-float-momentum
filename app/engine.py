"""Combined scanner + indicator engine. Pure logic, no network, no wall clock.

Scans (Original Stock Scanner)
  hod      Small-cap high-of-day momentum (alert stream)
  gappers  Top gap-ups (ranked table, built on demand)
  pmh      1-minute close over pre-market high AND prior-day high, on a
           volume spike, 9:30-9:45 ET (alert stream, once per symbol per day)
  halts    Halt / resume events from the LULD feed (alert stream)

Scans (SMB Capital Low-Float Momentum video)
  pm_movers      Scanner 1: $1-$20, Chg >= 20%, PM vol >= 500K, float <= 50M
  rvol_movers    Scanner 2: $1-$20, Chg >= 25%, Vol >= 1M, day RVOL >= 5
  near_high_vwap Scanner 3: $1-$20, Chg >= 20%, Vol >= 2M, above VWAP, <= 20% of HOD

Indicator
  breakouts      Tight above-VWAP consolidation base + volume-confirmed breakout,
                 entry/stop/risk/shares sizing, and upside LULD halt trail stop.

All clock decisions use the timestamps on the data, so the engine can be replayed.
"""
from __future__ import annotations

import itertools
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional
from zoneinfo import ZoneInfo

from .config import ScanSettings
from .indicator import (
    aggregate_bars,
    compute_vwap_series,
    detect_bases_and_breakouts,
    position_size,
)

ET = ZoneInfo("America/New_York")

PM_START = 4 * 60        # 04:00 ET, minutes since midnight
RTH_OPEN = 9 * 60 + 30   # 09:30
RTH_CLOSE = 16 * 60      # 16:00
AH_END = 20 * 60         # 20:00
RTH_MINUTES = RTH_CLOSE - RTH_OPEN

LULD_HALT = 17    # "Suspended Halt Pause"
LULD_REOPEN = 18  # "Reopening Update"

_STATE_PRIORITY = {"HALT_TRAIL": 0, "BREAKOUT": 1, "BASING": 2, "WATCH": 3, "IDLE": 4}


def et_parts(ts_ms: int) -> tuple[str, int]:
    """(ET date as YYYY-MM-DD, minutes since ET midnight) for a Unix-ms timestamp."""
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).astimezone(ET)
    return dt.strftime("%Y-%m-%d"), dt.hour * 60 + dt.minute


@dataclass
class Sym:
    ticker: str
    type: str = ""
    prev_close: float = 0.0
    prev_high: float = 0.0
    avg_vol: float = 0.0
    float_shares: Optional[float] = None
    # intraday
    last: float = 0.0
    open: float = 0.0            # official 9:30 open, 0 until known
    cum_vol: float = 0.0
    pm_vol: float = 0.0          # volume accumulated before 09:30 ET
    pm_last: float = 0.0         # last price seen before 09:30 ET
    session_high: float = 0.0    # high since 04:00, extended hours included
    pm_high: float = 0.0         # high between 04:00 and 09:30
    ready: bool = True           # False while waiting for an intraday backfill
    # closed 1-minute history for today (since 04:00 ET)
    bars: list[dict] = field(default_factory=list)
    cum_pv: float = 0.0          # closed bars cumulative sum(tp * v)
    cum_vwap_vol: float = 0.0    # closed bars cumulative sum(v)
    vwap: float = 0.0            # latest live VWAP (closed + forming bar)
    # current 1-minute bar
    bar_min: int = -1            # Unix minute of the open bar, -1 = none
    bar_o: float = 0.0
    bar_h: float = 0.0
    bar_l: float = 0.0
    bar_c: float = 0.0
    bar_v: float = 0.0
    prev_bar_close: float = 0.0
    bar_vols: deque = field(default_factory=lambda: deque(maxlen=10))    # closed 1-min volumes
    min_vols: deque = field(default_factory=lambda: deque(maxlen=6))     # (unix_minute, volume)
    pmh_fired: bool = False
    halted: bool = False
    halt_events: list[dict] = field(default_factory=list)
    # indicator state
    active_base: Optional[dict] = None
    breakouts: list[dict] = field(default_factory=list)
    last_breakout_bar_t: int = 0
    halt_trail: Optional[dict] = None
    setup_state: str = "IDLE"

    def reset_day(self) -> None:
        self.last = self.open = self.cum_vol = 0.0
        self.pm_vol = self.pm_last = 0.0
        self.session_high = self.pm_high = 0.0
        self.ready = True
        self.bars.clear()
        self.cum_pv = self.cum_vwap_vol = self.vwap = 0.0
        self.bar_min = -1
        self.bar_o = self.bar_h = self.bar_l = self.bar_c = self.bar_v = 0.0
        self.prev_bar_close = 0.0
        self.bar_vols.clear()
        self.min_vols.clear()
        self.pmh_fired = False
        self.halted = False
        self.halt_events.clear()
        self.active_base = None
        self.breakouts.clear()
        self.last_breakout_bar_t = 0
        self.halt_trail = None
        self.setup_state = "IDLE"

    def change_pct(self) -> Optional[float]:
        if self.prev_close > 0 and self.last > 0:
            return (self.last / self.prev_close - 1) * 100
        return None

    def vol_5m(self, now_min: int) -> float:
        return sum(v for m, v in self.min_vols if m > now_min - 5)

    def dist_hod_pct(self) -> Optional[float]:
        if self.session_high > 0 and self.last > 0:
            return max(0.0, (self.session_high - self.last) / self.session_high * 100.0)
        return None

    def live_bar(self) -> Optional[dict]:
        if self.bar_min == -1:
            return None
        return {
            "t": self.bar_min * 60_000,
            "o": self.bar_o,
            "h": self.bar_h,
            "l": self.bar_l,
            "c": self.bar_c,
            "v": self.bar_v,
        }

    def update_live_vwap(self) -> float:
        if self.bar_min != -1 and self.bar_v > 0:
            tp = (self.bar_h + self.bar_l + self.bar_c) / 3.0
            total_pv = self.cum_pv + tp * self.bar_v
            total_v = self.cum_vwap_vol + self.bar_v
            self.vwap = total_pv / total_v if total_v > 0 else self.last
        elif self.cum_vwap_vol > 0:
            self.vwap = self.cum_pv / self.cum_vwap_vol
        elif self.last > 0:
            self.vwap = self.last
        return self.vwap


class Engine:
    def __init__(self, cfg: ScanSettings, on_alert: Optional[Callable[[dict], None]] = None):
        self.cfg = cfg
        self.on_alert = on_alert or (lambda a: None)
        self.syms: dict[str, Sym] = {}
        self.types_loaded = False
        self.trading_date = ""
        self.now_ms = 0
        self.alerts: dict[str, deque] = {
            k: deque(maxlen=300) for k in ("hod", "pmh", "halts", "breakouts")
        }
        self._ids = itertools.count(1)
        self._open_bars: set[str] = set()
        self._last_hod: dict[str, dict] = {}
        self.want_backfill: set[str] = set()
        self.stats = {"aggs": 0, "luld": 0}

    # ------------------------------------------------------------------ reference
    def sym(self, ticker: str) -> Sym:
        s = self.syms.get(ticker)
        if s is None:
            s = self.syms[ticker] = Sym(ticker)
        return s

    def load_types(self, types: dict[str, str]) -> None:
        for t, typ in types.items():
            self.sym(t).type = typ
        self.types_loaded = bool(types)

    def load_floats(self, floats: dict[str, float]) -> None:
        for t, f in floats.items():
            self.sym(t).float_shares = f

    def load_daily(self, daily: dict[str, dict]) -> None:
        """daily: ticker -> {avg_vol, prev_close, prev_high} from completed sessions."""
        for t, d in daily.items():
            s = self.sym(t)
            s.avg_vol = d.get("avg_vol", s.avg_vol)
            s.prev_close = d.get("prev_close", s.prev_close)
            s.prev_high = d.get("prev_high", s.prev_high)

    def load_snapshot(self, rows: list[dict], needs_backfill: bool) -> list[str]:
        """Apply a full-market snapshot. Returns tickers that should be backfilled."""
        to_backfill = []
        for r in rows:
            t = r.get("ticker")
            if not t:
                continue
            s = self.sym(t)
            prev = r.get("prevDay") or {}
            if prev.get("c"):
                s.prev_close = prev["c"]
                s.prev_high = prev.get("h") or s.prev_high
            mn = r.get("min") or {}
            day = r.get("day") or {}
            last = (r.get("lastTrade") or {}).get("p") or mn.get("c") or day.get("c") or 0
            vol = mn.get("av") or day.get("v") or 0
            if last and not s.last:
                s.last = last
            if vol > s.cum_vol:
                s.cum_vol = vol
            if needs_backfill and vol > 0:
                s.ready = False
                to_backfill.append(t)
        return to_backfill

    def apply_backfill(self, ticker: str, bars: list[dict], emit_alerts: bool = False) -> None:
        """bars: today's 1-minute bars [{t (ms), o, h, l, c, v}] from 04:00 ET.

        Merges cleanly by Unix minute so periodic refreshes (e.g. Webull M1 updates)
        update OHLCV values without duplicating bars or corrupting cumulative VWAP.
        """
        s = self.sym(ticker)
        merged: dict[int, dict] = {}
        for existing in s.bars:
            merged[existing["t"]] = existing

        for b in bars:
            date, m = et_parts(b["t"])
            if self.trading_date and date != self.trading_date:
                continue
            if m < PM_START or m >= AH_END:
                continue
            t_min = (b["t"] // 60_000) * 60_000
            merged[t_min] = {
                "t": t_min,
                "o": b["o"],
                "h": b["h"],
                "l": b["l"],
                "c": b["c"],
                "v": b.get("v", 0.0),
            }

        clean = [merged[t] for t in sorted(merged)]
        pm_vol = 0.0
        pm_last = 0.0
        cum_pv = 0.0
        cum_v = 0.0
        for bar in clean:
            _, m = et_parts(bar["t"])
            s.session_high = max(s.session_high, bar["h"])
            if m < RTH_OPEN:
                s.pm_high = max(s.pm_high, bar["h"])
                pm_vol += bar["v"]
                pm_last = bar["c"]
            tp = (bar["h"] + bar["l"] + bar["c"]) / 3.0
            cum_pv += tp * bar["v"]
            cum_v += bar["v"]

        s.bars = clean
        s.cum_pv = cum_pv
        s.cum_vwap_vol = cum_v
        if pm_vol > s.pm_vol:
            s.pm_vol = pm_vol
        if pm_last and not s.pm_last:
            s.pm_last = pm_last
        if clean and not s.last:
            s.last = clean[-1]["c"]
        if cum_v > s.cum_vol:
            s.cum_vol = cum_v
        s.update_live_vwap()

        recent = clean[-10:]
        if recent and not s.bar_vols:
            s.bar_vols.extend(b["v"] for b in recent)
        if recent and not s.min_vols:
            s.min_vols.extend((b["t"] // 60_000, b["v"]) for b in recent[-6:])
        if clean and not s.prev_bar_close:
            s.prev_bar_close = clean[-1]["c"]

        s.ready = True
        self._analyze_symbol(s, emit_alerts=emit_alerts)

    # ------------------------------------------------------------------ metrics
    def expected_fraction(self, minute: int) -> float:
        """Share of a normal day's volume expected to be done by this time of day."""
        pm = self.cfg.premarket_volume_share
        if minute <= PM_START:
            return 0.002
        if minute < RTH_OPEN:
            return 0.002 + (pm - 0.002) * (minute - PM_START) / (RTH_OPEN - PM_START)
        if minute < RTH_CLOSE:
            return pm + (0.97 - pm) * (minute - RTH_OPEN) / RTH_MINUTES
        return 0.97 + 0.03 * min(1.0, (minute - RTH_CLOSE) / (AH_END - RTH_CLOSE))

    def rvol(self, s: Sym, minute: int) -> Optional[float]:
        if s.avg_vol <= 0:
            return None
        return s.cum_vol / (s.avg_vol * self.expected_fraction(minute))

    def rvol_day(self, s: Sym) -> Optional[float]:
        """Simple relative volume used in video Scanner 2: today's volume / 20-day avg."""
        if s.avg_vol <= 0:
            return None
        return s.cum_vol / s.avg_vol

    def rvol_5m_pct(self, s: Sym, now_min: int) -> Optional[float]:
        """Last 5 minutes of volume vs an average 5 minutes of the regular session, in %."""
        if s.avg_vol <= 0:
            return None
        return s.vol_5m(now_min) / (s.avg_vol * 5 / RTH_MINUTES) * 100

    def _type_ok(self, s: Sym) -> bool:
        if not self.types_loaded:
            return True
        return s.type in self.cfg.types

    def _float_ok(self, s: Sym, max_float: float) -> bool:
        if s.float_shares is None:
            return self.cfg.hod_allow_unknown_float
        return s.float_shares <= max_float

    def _is_momentum_candidate(self, s: Sym) -> bool:
        c = self.cfg
        if not self._type_ok(s):
            return False
        if not (c.hod_min_price <= s.last <= c.hod_max_price):
            return False
        if not self._float_ok(s, c.hod_max_float):
            return False
        chg = s.change_pct()
        if chg is None or chg < 10.0:
            return False
        return True

    def _row(self, s: Sym, minute: int, now_min: int) -> dict:
        r = self.rvol(s, minute)
        rd = self.rvol_day(s)
        r5 = self.rvol_5m_pct(s, now_min)
        chg = s.change_pct()
        dh = s.dist_hod_pct()
        return {
            "sym": s.ticker,
            "price": round(s.last, 4),
            "vwap": round(s.vwap, 4) if s.vwap else None,
            "vol": int(s.cum_vol),
            "pm_vol": int(s.pm_vol),
            "float": s.float_shares,
            "rvol": round(r, 2) if r is not None else None,
            "rvol_day": round(rd, 2) if rd is not None else None,
            "rvol5": round(r5, 1) if r5 is not None else None,
            "gap": round(chg, 2) if chg is not None else None,
            "dist_hod": round(dh, 2) if dh is not None else None,
            "state": s.setup_state,
            "halted": s.halted,
        }

    def _emit(self, scan: str, ts_ms: int, row: dict, **extra) -> dict:
        alert = {
            "id": next(self._ids),
            "scan": scan,
            "t": ts_ms,
            "count": 1,
            "span": 0,
            **row,
            **extra,
        }
        self.alerts[scan].appendleft(alert)
        self.on_alert(alert)
        return alert

    # ------------------------------------------------------------------ indicator
    def _analyze_symbol(self, s: Sym, emit_alerts: bool = False, include_live: bool = False) -> None:
        if not s.bars:
            return
        vwaps = compute_vwap_series(s.bars)
        live = s.live_bar() if include_live else None
        res = detect_bases_and_breakouts(
            s.bars, vwaps, s.session_high, s.halt_events, self.cfg, live_bar=live
        )
        s.active_base = res["active_base"]
        s.breakouts = res["breakouts"]
        s.halt_trail = res["halt_trail"]
        s.setup_state = res["state"]

        if emit_alerts and s.breakouts and self._is_momentum_candidate(s):
            latest = s.breakouts[-1]
            if latest["t"] > s.last_breakout_bar_t:
                s.last_breakout_bar_t = latest["t"]
                ts_ms = latest["t"] if latest.get("live") else latest["t"] + 60_000
                _, minute = et_parts(ts_ms)
                row = self._row(s, minute, latest["t"] // 60_000)
                row["price"] = latest["price"]
                self._emit(
                    "breakouts",
                    ts_ms,
                    row,
                    entry=latest["entry"],
                    stop=latest["stop"],
                    risk_per_share=latest["risk_per_share"],
                    risk_pct=latest["risk_pct"],
                    vol_mult=latest["vol_mult"],
                    grade=latest["grade"],
                    base_bars=latest["base"]["bars"],
                    range_high=latest["base"]["range_high"],
                    range_low=latest["base"]["range_low"],
                    vol_decline_pct=latest["base"]["vol_decline_pct"],
                )
        elif not emit_alerts and s.breakouts:
            s.last_breakout_bar_t = max(s.last_breakout_bar_t, s.breakouts[-1]["t"])

    def _matched_scanners(self, s: Sym) -> list[str]:
        c = self.cfg
        out: list[str] = []
        chg = s.change_pct() or 0.0
        rd = self.rvol_day(s) or 0.0
        dh = s.dist_hod_pct()
        if (
            self._type_ok(s)
            and c.pm_min_price <= s.last <= c.pm_max_price
            and chg >= c.pm_min_chg_pct
            and s.pm_vol >= c.pm_min_volume
            and self._float_ok(s, c.pm_max_float)
        ):
            out.append("S1")
        if (
            self._type_ok(s)
            and c.rvol_scan_min_price <= s.last <= c.rvol_scan_max_price
            and chg >= c.rvol_scan_min_chg_pct
            and s.cum_vol >= c.rvol_scan_min_volume
            and rd >= c.rvol_scan_min_rvol
        ):
            out.append("S2")
        if (
            self._type_ok(s)
            and c.nh_min_price <= s.last <= c.nh_max_price
            and chg >= c.nh_min_chg_pct
            and s.cum_vol >= c.nh_min_volume
            and s.vwap > 0
            and s.last > s.vwap
            and dh is not None
            and dh <= c.nh_max_dist_hod_pct
        ):
            out.append("S3")
        return out

    # ------------------------------------------------------------------ stream
    def _roll_day(self, date: str) -> None:
        if date == self.trading_date:
            return
        if self.trading_date:
            for s in self.syms.values():
                s.reset_day()
            self._open_bars.clear()
            self._last_hod.clear()
        self.trading_date = date

    def on_agg(self, m: dict) -> None:
        """One per-second aggregate from the stream (event type A)."""
        self.stats["aggs"] += 1
        ts = m["e"]
        start = m["s"]
        if ts > self.now_ms:
            self.now_ms = ts
        date, minute = et_parts(start)
        self._roll_day(date)
        if minute < PM_START or minute >= AH_END:
            return
        s = self.sym(m["sym"])
        if m.get("otc"):
            return
        price, high, low, vol = m["c"], m["h"], m["l"], m.get("v", 0)
        unix_min = start // 60_000

        # 1-minute bar
        if s.bar_min != unix_min:
            if s.bar_min != -1:
                self._close_bar(s)
            s.bar_min, s.bar_o, s.bar_h, s.bar_l, s.bar_v = unix_min, m["o"], high, low, 0.0
            self._open_bars.add(s.ticker)
        s.bar_h = max(s.bar_h, high)
        s.bar_l = min(s.bar_l, low)
        s.bar_c = price
        s.bar_v += vol
        if s.min_vols and s.min_vols[-1][0] == unix_min:
            s.min_vols[-1] = (unix_min, s.min_vols[-1][1] + vol)
        else:
            s.min_vols.append((unix_min, vol))

        s.last = price
        av = m.get("av") or 0
        if av:
            s.cum_vol = max(s.cum_vol, av)
        else:
            s.cum_vol += vol
        if m.get("op") and minute >= RTH_OPEN:
            s.open = m["op"]

        if minute < RTH_OPEN:
            if high > s.pm_high:
                s.pm_high = high
            s.pm_vol = max(s.pm_vol + vol, s.cum_vol)
            s.pm_last = price

        s.update_live_vwap()

        new_high = high > s.session_high
        had_high = s.session_high > 0
        if new_high:
            s.session_high = high
        if new_high and had_high:
            if s.ready:
                self._check_hod(s, ts, minute, unix_min)
            else:
                chg = s.change_pct()
                if chg is not None and chg >= self.cfg.hod_min_change_pct and self._type_ok(s):
                    self.want_backfill.add(s.ticker)

        # Live breakout detection when a qualified symbol has an active consolidation base
        if (
            s.ready
            and s.active_base is not None
            and s.active_base["avg_vol"] > 0
            and price > s.active_base["range_high"]
            and s.bar_v >= self.cfg.breakout_vol_mult * s.active_base["avg_vol"]
            and self._is_momentum_candidate(s)
        ):
            self._analyze_symbol(s, emit_alerts=True, include_live=True)

    def _check_hod(self, s: Sym, ts: int, minute: int, unix_min: int) -> None:
        c = self.cfg
        if not self._type_ok(s):
            return
        if not (c.hod_min_price <= s.last <= c.hod_max_price):
            return
        if not self._float_ok(s, c.hod_max_float):
            return
        chg = s.change_pct()
        if chg is None or chg < c.hod_min_change_pct:
            return
        if s.cum_vol < c.hod_min_volume or s.vol_5m(unix_min) < c.hod_min_vol_5m:
            return
        r = self.rvol(s, minute)
        if r is None or r < c.hod_min_rvol:
            return
        row = self._row(s, minute, unix_min)
        prev = self._last_hod.get(s.ticker)
        merge_ms = c.hod_merge_seconds * 1000
        if (
            prev is not None
            and ts - prev["t_last"] <= merge_ms
            and ts - prev["t"] <= merge_ms * 4
            and any(a is prev for a in self.alerts["hod"])
        ):
            prev.update(row)
            prev["count"] += 1
            prev["t_last"] = ts
            prev["span"] = max(1, round((ts - prev["t"]) / 1000))
            self.on_alert(prev)
            return
        self._last_hod[s.ticker] = self._emit("hod", ts, row, t_last=ts)

    def _close_bar(self, s: Sym) -> None:
        self._open_bars.discard(s.ticker)
        bar_start_ms = s.bar_min * 60_000
        _, minute = et_parts(bar_start_ms)

        closed_bar = {
            "t": bar_start_ms,
            "o": s.bar_o,
            "h": s.bar_h,
            "l": s.bar_l,
            "c": s.bar_c,
            "v": s.bar_v,
        }
        if not s.bars or s.bars[-1]["t"] < bar_start_ms:
            s.bars.append(closed_bar)
            tp = (closed_bar["h"] + closed_bar["l"] + closed_bar["c"]) / 3.0
            s.cum_pv += tp * closed_bar["v"]
            s.cum_vwap_vol += closed_bar["v"]
            s.vwap = s.cum_pv / s.cum_vwap_vol if s.cum_vwap_vol > 0 else closed_bar["c"]

        self._check_pmh(s, bar_start_ms + 60_000, minute)
        s.bar_vols.append(s.bar_v)
        s.prev_bar_close = s.bar_c
        s.bar_min = -1
        s.bar_v = 0.0

        if s.ready and self._is_momentum_candidate(s):
            self._analyze_symbol(s, emit_alerts=True, include_live=False)

    def _check_pmh(self, s: Sym, close_ts: int, minute: int) -> None:
        c = self.cfg
        if s.pmh_fired or not s.ready:
            return
        if not (RTH_OPEN <= minute < RTH_OPEN + c.pmh_window_minutes):
            return
        if s.pm_high <= 0 or s.prev_high <= 0:
            return
        level = max(s.pm_high, s.prev_high)
        if s.bar_c <= level:
            return
        crossed = s.bar_l <= level or (0 < s.prev_bar_close <= level)
        if not crossed:
            return
        if not self._type_ok(s) or s.bar_c < c.pmh_min_price or s.avg_vol < c.pmh_min_avg_volume:
            return
        r = self.rvol(s, minute + 1)
        if r is None or r < c.pmh_min_rvol:
            return
        if len(s.bar_vols) >= 3:
            base = sum(s.bar_vols) / len(s.bar_vols)
            if base > 0 and s.bar_v < c.pmh_bar_vol_mult * base:
                return
        s.pmh_fired = True
        row = self._row(s, minute + 1, s.bar_min)
        row["price"] = round(s.bar_c, 4)
        self._emit(
            "pmh",
            close_ts,
            row,
            pmh=round(s.pm_high, 4),
            pdh=round(s.prev_high, 4),
            bar_vol=int(s.bar_v),
        )

    def tick(self, now_ms: int) -> None:
        """Call about once a second: closes 1-minute bars whose minute has ended."""
        cur = now_ms // 60_000
        for t in [t for t in self._open_bars if self.syms[t].bar_min < cur]:
            self._close_bar(self.syms[t])

    def on_luld(self, m: dict) -> None:
        self.stats["luld"] += 1
        inds = m.get("i") or []
        t = m.get("t") or self.now_ms
        if t > 10**14:  # nanoseconds
            t //= 10**6
        s = self.sym(m["T"])
        if LULD_HALT in inds and not s.halted:
            s.halted = True
            kind = "HALT"
        elif LULD_REOPEN in inds and s.halted:
            s.halted = False
            kind = "RESUME"
        else:
            return
        s.halt_events.append({
            "t": t,
            "kind": kind,
            "price": round(s.last, 4),
            "band_low": m.get("l"),
            "band_high": m.get("h"),
        })
        if s.breakouts:
            self._analyze_symbol(s, emit_alerts=False, include_live=False)
        _, minute = et_parts(t)
        self._emit(
            "halts",
            t,
            self._row(s, minute, t // 60_000),
            kind=kind,
            band_low=m.get("l"),
            band_high=m.get("h"),
        )

    # ------------------------------------------------------------------ tables
    def gappers(self) -> list[dict]:
        c = self.cfg
        if not self.now_ms:
            return []
        _, minute = et_parts(self.now_ms)
        now_min = self.now_ms // 60_000
        rows = []
        for s in self.syms.values():
            if s.last < c.gap_min_price or s.prev_close <= 0 or s.cum_vol < c.gap_min_volume:
                continue
            ref = s.open if s.open > 0 else s.last
            gap = (ref / s.prev_close - 1) * 100
            if gap < c.gap_min_pct or not self._type_ok(s):
                continue
            row = self._row(s, minute, now_min)
            row["chg"] = row["gap"]
            row["gap"] = round(gap, 2)
            row["pmh"] = round(s.pm_high, 4) if s.pm_high else None
            rows.append(row)
        rows.sort(key=lambda r: r["gap"], reverse=True)
        return rows[: c.gap_rows]

    def pm_movers(self) -> list[dict]:
        """Video Scanner 1: Premarket low-float movers ($1-$20, >=20%, PM vol >=500K, float <=50M)."""
        c = self.cfg
        if not self.now_ms:
            return []
        _, minute = et_parts(self.now_ms)
        now_min = self.now_ms // 60_000
        rows = []
        for s in self.syms.values():
            if not self._type_ok(s) or s.prev_close <= 0:
                continue
            ref_price = s.last if minute < RTH_OPEN else (s.pm_last or s.last)
            if not (c.pm_min_price <= ref_price <= c.pm_max_price):
                continue
            if not self._float_ok(s, c.pm_max_float):
                continue
            if s.pm_vol < c.pm_min_volume:
                continue
            pm_chg = (ref_price / s.prev_close - 1) * 100.0
            if pm_chg < c.pm_min_chg_pct:
                continue
            row = self._row(s, minute, now_min)
            row["pm_chg"] = round(pm_chg, 2)
            rows.append(row)
        rows.sort(key=lambda r: r["pm_chg"], reverse=True)
        return rows[: c.gap_rows]

    def rvol_movers(self) -> list[dict]:
        """Video Scanner 2: High Relative Volume ($1-$20, >=25%, vol >=1M, day RVOL >=5)."""
        c = self.cfg
        if not self.now_ms:
            return []
        _, minute = et_parts(self.now_ms)
        now_min = self.now_ms // 60_000
        rows = []
        for s in self.syms.values():
            if not self._type_ok(s) or not (c.rvol_scan_min_price <= s.last <= c.rvol_scan_max_price):
                continue
            chg = s.change_pct()
            if chg is None or chg < c.rvol_scan_min_chg_pct:
                continue
            if s.cum_vol < c.rvol_scan_min_volume:
                continue
            rd = self.rvol_day(s)
            if rd is None or rd < c.rvol_scan_min_rvol:
                continue
            rows.append(self._row(s, minute, now_min))
        rows.sort(key=lambda r: r["rvol_day"] or 0.0, reverse=True)
        return rows[: c.gap_rows]

    def near_high_vwap(self) -> list[dict]:
        """Video Scanner 3: Near HOD above VWAP ($1-$20, >=20%, vol >=2M, >VWAP, <=20% off HOD)."""
        c = self.cfg
        if not self.now_ms:
            return []
        _, minute = et_parts(self.now_ms)
        now_min = self.now_ms // 60_000
        rows = []
        for s in self.syms.values():
            if not self._type_ok(s) or not (c.nh_min_price <= s.last <= c.nh_max_price):
                continue
            chg = s.change_pct()
            if chg is None or chg < c.nh_min_chg_pct:
                continue
            if s.cum_vol < c.nh_min_volume or s.vwap <= 0 or s.last <= s.vwap:
                continue
            dh = s.dist_hod_pct()
            if dh is None or dh > c.nh_max_dist_hod_pct:
                continue
            rows.append(self._row(s, minute, now_min))
        rows.sort(key=lambda r: (r["dist_hod"] if r["dist_hod"] is not None else 999.0, -(r["gap"] or 0.0)))
        return rows[: c.gap_rows]

    def active_setups(self) -> list[dict]:
        """Combined setup queue: HALT_TRAIL > BREAKOUT > BASING, sorted by change %."""
        if not self.now_ms:
            return []
        _, minute = et_parts(self.now_ms)
        now_min = self.now_ms // 60_000
        rows = []
        for s in self.syms.values():
            if s.setup_state not in ("HALT_TRAIL", "BREAKOUT", "BASING"):
                continue
            if not self._is_momentum_candidate(s):
                continue
            row = self._row(s, minute, now_min)
            row["scanners"] = self._matched_scanners(s)
            if s.active_base:
                row["range_high"] = s.active_base["range_high"]
                row["range_low"] = s.active_base["range_low"]
                row["base_bars"] = s.active_base["bars"]
                row["vol_decline_pct"] = s.active_base["vol_decline_pct"]
                row["entry"] = round(s.active_base["range_high"] + self.cfg.breakout_tick_offset, 4)
                row["stop"] = round(s.active_base["range_low"] - self.cfg.breakout_tick_offset, 4)
            elif s.breakouts:
                bo = s.breakouts[-1]
                row["range_high"] = bo["base"]["range_high"]
                row["range_low"] = bo["base"]["range_low"]
                row["base_bars"] = bo["base"]["bars"]
                row["vol_decline_pct"] = bo["base"]["vol_decline_pct"]
                row["entry"] = bo["entry"]
                row["stop"] = s.halt_trail["trail_stop"] if s.halt_trail else bo["stop"]
                row["vol_mult"] = bo["vol_mult"]
                row["grade"] = bo["grade"]
            rows.append(row)
        rows.sort(key=lambda r: (_STATE_PRIORITY.get(r["state"], 9), -(r["gap"] or 0.0)))
        return rows[: self.cfg.gap_rows]

    def chart_payload(self, ticker: str, tf: int = 1, risk_budget: Optional[float] = None) -> dict:
        """Full chart + indicator + checklist + risk sizing payload for one ticker."""
        sym = ticker.strip().upper()
        s = self.syms.get(sym)
        if s is None:
            return {"sym": sym, "found": False, "bars": [], "vwaps": []}

        c = self.cfg
        budget = c.default_risk_budget if risk_budget is None else max(0.0, float(risk_budget))
        now_ms = self.now_ms or (s.bars[-1]["t"] + 60_000 if s.bars else 0)
        _, minute = et_parts(now_ms) if now_ms else ("", RTH_OPEN)
        now_min = now_ms // 60_000 if now_ms else 0

        raw_bars = [dict(b) for b in s.bars]
        live = s.live_bar()
        if live is not None and (not raw_bars or live["t"] > raw_bars[-1]["t"]):
            raw_bars.append(live)

        # Run indicator against closed bars + live forming bar for crisp chart overlays
        closed_vwaps = compute_vwap_series(s.bars)
        ind = detect_bases_and_breakouts(
            s.bars,
            closed_vwaps,
            s.session_high,
            s.halt_events,
            c,
            live_bar=live,
        )

        # Aggregate for requested chart timeframe (1, 2, or 5m) and align VWAP
        tf = tf if tf in (1, 2, 5) else 1
        chart_bars = aggregate_bars(raw_bars, tf)
        chart_vwaps = [round(v, 4) for v in compute_vwap_series(chart_bars)]

        active_base = ind["active_base"]
        breakouts = ind["breakouts"]
        halt_trail = ind["halt_trail"]
        state = ind["state"]

        # Risk & position sizing always uses initial stop (trail stop is tracked separately)
        risk_calc: Optional[dict] = None
        if halt_trail and breakouts:
            bo = breakouts[-1]
            risk_calc = position_size(bo["entry"], bo["stop"], budget)
            risk_calc["initial_stop"] = bo["stop"]
            risk_calc["trail_stop"] = halt_trail["trail_stop"]
            risk_calc["source"] = "HALT_TRAIL"
        elif breakouts:
            bo = breakouts[-1]
            risk_calc = position_size(bo["entry"], bo["stop"], budget)
            risk_calc["source"] = "BREAKOUT"
        elif active_base:
            entry = active_base["range_high"] + c.breakout_tick_offset
            stop = active_base["range_low"] - c.breakout_tick_offset
            risk_calc = position_size(entry, stop, budget)
            risk_calc["source"] = "ACTIVE_BASE"

        chg = s.change_pct()
        r_time = self.rvol(s, minute) if now_ms else None
        r_day = self.rvol_day(s)
        r_5m = self.rvol_5m_pct(s, now_min) if now_ms else None
        dh = s.dist_hod_pct()
        above_vwap = bool(s.vwap > 0 and s.last >= s.vwap)

        # Qualification checklist (every key rule evaluated live)
        latest_bo = breakouts[-1] if breakouts else None
        base_ref = active_base or (latest_bo["base"] if latest_bo else None)
        checklist = [
            {
                "key": "price",
                "label": f"Price ${c.hod_min_price:g}–${c.hod_max_price:g}",
                "ok": c.hod_min_price <= s.last <= c.hod_max_price,
                "value": f"${s.last:.2f}" if s.last else "-",
            },
            {
                "key": "float",
                "label": f"Float ≤ {int(c.hod_max_float / 1e6)}M",
                "ok": self._float_ok(s, c.hod_max_float),
                "value": f"{s.float_shares / 1e6:.1f}M" if s.float_shares else "n/a",
            },
            {
                "key": "chg",
                "label": f"Chg ≥ {c.rvol_scan_min_chg_pct:g}%",
                "ok": chg is not None and chg >= c.rvol_scan_min_chg_pct,
                "value": f"{chg:+.1f}%" if chg is not None else "-",
            },
            {
                "key": "rvol",
                "label": f"Day RVOL ≥ {c.rvol_scan_min_rvol:g}x",
                "ok": r_day is not None and r_day >= c.rvol_scan_min_rvol,
                "value": f"{r_day:.1f}x" if r_day is not None else "-",
            },
            {
                "key": "vwap",
                "label": "Above VWAP",
                "ok": above_vwap,
                "value": f"${s.vwap:.2f}" if s.vwap else "-",
            },
            {
                "key": "base",
                "label": f"Tight Base (≤{c.base_max_range_pct:g}%)",
                "ok": base_ref is not None,
                "value": f"{base_ref['range_pct']:.1f}% ({base_ref['bars']}m)" if base_ref else "forming",
            },
            {
                "key": "vol_dry",
                "label": "Vol Contraction",
                "ok": base_ref is not None and base_ref["vol_decline_pct"] > 0,
                "value": f"-{base_ref['vol_decline_pct']:.0f}%" if base_ref else "-",
            },
            {
                "key": "vol_bo",
                "label": f"Breakout Vol ≥ {c.breakout_vol_mult:g}x",
                "ok": latest_bo is not None,
                "value": f"{latest_bo['vol_mult']:.2f}x ({latest_bo['grade']})" if latest_bo else "waiting",
            },
        ]

        return {
            "sym": sym,
            "found": True,
            "ready": s.ready,
            "tf": tf,
            "state": state,
            "halted": s.halted,
            "scanners": self._matched_scanners(s),
            "quote": {
                "price": round(s.last, 4),
                "vwap": round(s.vwap, 4) if s.vwap else None,
                "chg": round(chg, 2) if chg is not None else None,
                "vol": int(s.cum_vol),
                "pm_vol": int(s.pm_vol),
                "float": s.float_shares,
                "rvol": round(r_time, 2) if r_time is not None else None,
                "rvol_day": round(r_day, 2) if r_day is not None else None,
                "rvol5": round(r_5m, 1) if r_5m is not None else None,
                "dist_hod": round(dh, 2) if dh is not None else None,
                "avg_vol": int(s.avg_vol) if s.avg_vol else None,
            },
            "levels": {
                "pmh": round(s.pm_high, 4) if s.pm_high else None,
                "pdh": round(s.prev_high, 4) if s.prev_high else None,
                "hod": round(s.session_high, 4) if s.session_high else None,
                "prev_close": round(s.prev_close, 4) if s.prev_close else None,
            },
            "bars": chart_bars,
            "vwaps": chart_vwaps,
            "active_base": active_base,
            "breakouts": breakouts,
            "halt_trail": halt_trail,
            "halts": s.halt_events,
            "checklist": checklist,
            "risk_calc": risk_calc,
        }
