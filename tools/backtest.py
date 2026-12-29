"""5-year lookahead-free backtester for the Small Float Momentum indicator.

Uses unadjusted Massive (formerly Polygon.io) historical grouped daily bars and
1-minute bars to replay the exact `app.indicator.detect_bases_and_breakouts`
rules with the Indicator Halt Trail exit rule and realistic momentum slippage.

Run:
    .venv\\Scripts\\python -m tools.backtest --start 2021-12-29 --end 2026-12-28 --risk 50
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import html
import json
import math
import re
import time
from collections import defaultdict, deque
from datetime import date, timedelta
from pathlib import Path
from typing import Optional

import httpx

from app.config import ROOT, ScanSettings, Settings
from app.engine import PM_START, RTH_CLOSE, RTH_OPEN, et_parts
from app.indicator import compute_vwap_series, detect_bases_and_breakouts

NON_COMMON_RE = re.compile(r"^[A-Z]{5,}[WUR]$")
SLIPPAGE_GRID = [
    (0.0000, 0.0000, "Ideal (0.00% / 0.00% halt)"),
    (0.0025, 0.0075, "Low (0.25% / 0.75% halt)"),
    (0.0050, 0.0150, "Realistic Baseline (0.50% / 1.50% halt)"),
    (0.0100, 0.0250, "Heavy (1.00% / 2.50% halt)"),
    (0.0150, 0.0350, "Extreme (1.50% / 3.50% halt)"),
]


def is_common_candidate(ticker: str, known_types: dict[str, str]) -> bool:
    if not ticker or "." in ticker or "-" in ticker or "/" in ticker:
        return False
    typ = known_types.get(ticker)
    if typ and typ not in ("CS", "ADRC"):
        return False
    if NON_COMMON_RE.match(ticker):
        return False
    return True


def detect_luld_halts_from_bars(bars: list[dict]) -> dict[int, dict]:
    """Detect probable upside LULD volatility halts on historical 1-minute bars.

    Returns `{bar_idx: {"halt_t", "halt_price", "trail_stop", "reopen_idx"}}`.
    Rule (RTH 09:30-15:55 ET):
      1. Next bar starts >= 4 minutes after current bar (5-min LULD pause signature).
      2. Price surged over preceding <= 5 bars by >= 18% (<$3) or >= 9% (>=$3).
    """
    halts: dict[int, dict] = {}
    n = len(bars)
    for k in range(n - 1):
        b = bars[k]
        _, minute = et_parts(b["t"])
        if minute < RTH_OPEN or minute >= RTH_CLOSE - 5:
            continue
        gap_ms = bars[k + 1]["t"] - b["t"]
        if gap_ms < 4 * 60_000:
            continue
        w_start = max(0, k - 5)
        min_low = min(bars[i]["l"] for i in range(w_start, k + 1) if bars[i]["l"] > 0)
        if min_low <= 0 or b["c"] <= 0:
            continue
        surge = b["c"] / min_low - 1.0
        thresh = 0.18 if b["c"] < 3.0 else 0.09
        if surge >= thresh:
            halts[k] = {
                "halt_t": b["t"],
                "halt_price": round(b["c"], 4),
                "trail_stop": round(b["c"] - 0.01, 4),
                "reopen_idx": k + 1,
                "surge_pct": round(surge * 100.0, 2),
            }
    return halts


def simulate_symbol_day(
    sym: str,
    day_str: str,
    bars: list[dict],
    prev_close: float,
    avg_vol: float,
    cfg: ScanSettings,
    risk_budget: float = 50.0,
    slip_pct: float = 0.005,
    halt_slip_pct: float = 0.015,
    exit_mode: str = "halt_trail",
    _precomputed: Optional[tuple[list[float], list[dict], dict[int, dict]]] = None,
) -> list[dict]:
    """Pure lookahead-free simulation for one (symbol, day).

    `exit_mode`:
      - "halt_trail": initial stop = range_low - $0.01; tighten to halt_price - $0.01
                      on each upside LULD halt > entry; flat at 15:55 ET.
      - "halt_trail_vwap": same halt trail + exit on 1m close < VWAP if not halted yet.
      - "fixed_2r": initial stop vs fixed 2R profit target (or 15:55 ET).
    """
    if not bars or prev_close <= 0 or avg_vol <= 0:
        return []

    if _precomputed is not None:
        vwaps, raw_breakouts, halt_map = _precomputed
    else:
        vwaps = compute_vwap_series(bars)
        ind = detect_bases_and_breakouts(bars, vwaps, 0.0, [], cfg)
        raw_breakouts = ind["breakouts"]
        halt_map = detect_luld_halts_from_bars(bars)

    if not raw_breakouts:
        return []

    # Prefix cumulative volumes for live-accurate Scanner 2 check at breakout time
    cum_vols: list[float] = []
    cv = 0.0
    for b in bars:
        cv += b.get("v", 0.0)
        cum_vols.append(cv)

    # Locate final RTH bar <= 15:55 ET
    eod_idx = len(bars) - 1
    for idx in range(len(bars) - 1, -1, -1):
        _, m = et_parts(bars[idx]["t"])
        if m <= RTH_CLOSE - 5:
            eod_idx = idx
            break

    trades: list[dict] = []
    busy_until_idx = -1

    for bo in raw_breakouts:
        bo_idx = bo["bar_idx"]
        if bo_idx <= busy_until_idx or bo_idx >= eod_idx:
            continue
        b = bars[bo_idx]
        _, minute = et_parts(b["t"])
        # Tradeable entry window: 07:00 - 15:30 ET
        if minute < 7 * 60 or minute > 15 * 60 + 30:
            continue

        # Point-in-time Scanner 2 qualification check at breakout bar close
        price = b["c"]
        if not (cfg.rvol_scan_min_price <= price <= cfg.rvol_scan_max_price):
            continue
        chg_pct = (price / prev_close - 1.0) * 100.0
        if chg_pct < cfg.rvol_scan_min_chg_pct:
            continue
        cum_v = cum_vols[bo_idx]
        min_vol_now = cfg.pm_min_volume if minute < RTH_OPEN else cfg.rvol_scan_min_volume
        if cum_v < min_vol_now:
            continue
        rvol_day = cum_v / avg_vol
        if rvol_day < cfg.rvol_scan_min_rvol:
            continue

        entry_fill = round(price * (1.0 + slip_pct), 4)
        initial_stop = float(bo["stop"])
        if initial_stop <= 0 or initial_stop >= entry_fill:
            continue
        risk_per_share = max(0.01, round(entry_fill - initial_stop, 4))
        shares = int(risk_budget // risk_per_share)
        if shares < 1:
            continue

        target_2r = round(entry_fill + 2.0 * risk_per_share, 4)
        active_stop = initial_stop
        halted_count = 0
        max_halt_price = 0.0
        exit_idx = eod_idx
        exit_fill = 0.0
        exit_reason = "EOD"
        pending_reopen_idx = -1

        for m_idx in range(bo_idx + 1, eod_idx + 1):
            bar = bars[m_idx]
            is_reopen_bar = (m_idx == pending_reopen_idx)
            pending_reopen_idx = -1

            # Conservative intra-bar ordering: check stop FIRST
            if bar["l"] <= active_stop:
                if is_reopen_bar and bar["o"] <= active_stop:
                    exit_fill = round(bar["o"] * (1.0 - halt_slip_pct), 4)
                else:
                    raw_exit = min(bar["o"], active_stop) if bar["o"] < active_stop else active_stop
                    exit_fill = round(raw_exit * (1.0 - slip_pct), 4)
                exit_idx = m_idx
                exit_reason = "HALT_TRAIL" if halted_count > 0 else "INIT_STOP"
                break

            if exit_mode == "fixed_2r" and bar["h"] >= target_2r:
                exit_fill = round(max(bar["o"], target_2r) * (1.0 - slip_pct), 4)
                exit_idx = m_idx
                exit_reason = "TARGET_2R"
                break

            if exit_mode == "halt_trail_vwap" and halted_count == 0 and bar["c"] < vwaps[m_idx]:
                exit_fill = round(bar["c"] * (1.0 - slip_pct), 4)
                exit_idx = m_idx
                exit_reason = "VWAP_EXIT"
                break

            # Upside LULD halt check -> ratchet trailing stop to halt_price - $0.01
            if exit_mode in ("halt_trail", "halt_trail_vwap") and m_idx in halt_map:
                h = halt_map[m_idx]
                if h["halt_price"] > entry_fill and h["trail_stop"] > active_stop:
                    active_stop = h["trail_stop"]
                    halted_count += 1
                    max_halt_price = max(max_halt_price, h["halt_price"])
                    pending_reopen_idx = h["reopen_idx"]

        if exit_fill <= 0:
            exit_fill = round(bars[eod_idx]["c"] * (1.0 - slip_pct), 4)
            exit_idx = eod_idx
            exit_reason = "EOD"

        pnl = round((exit_fill - entry_fill) * shares, 2)
        actual_risk = risk_per_share * shares
        r_mult = round(pnl / actual_risk, 3) if actual_risk > 0 else 0.0
        hold_min = max(1, (bars[exit_idx]["t"] - b["t"]) // 60_000)

        trades.append({
            "date": day_str,
            "year": day_str[:4],
            "sym": sym,
            "entry_t": b["t"],
            "exit_t": bars[exit_idx]["t"],
            "hold_min": int(hold_min),
            "grade": bo["grade"],
            "vol_mult": bo["vol_mult"],
            "base_bars": bo["base"]["bars"],
            "base_range_pct": bo["base"]["range_pct"],
            "vol_decline_pct": bo["base"]["vol_decline_pct"],
            "rvol_day": round(rvol_day, 1),
            "chg_pct": round(chg_pct, 1),
            "entry": entry_fill,
            "init_stop": initial_stop,
            "final_stop": active_stop,
            "exit": exit_fill,
            "shares": shares,
            "risk_dollars": round(actual_risk, 2),
            "pnl": pnl,
            "r_mult": r_mult,
            "exit_reason": exit_reason,
            "halted_count": halted_count,
            "max_halt_price": max_halt_price,
        })
        busy_until_idx = exit_idx

    return trades


def summarize_trades(trades: list[dict]) -> dict:
    n = len(trades)
    if n == 0:
        return {
            "trades": 0, "wins": 0, "losses": 0, "win_rate": 0.0,
            "net_pnl": 0.0, "gross_profit": 0.0, "gross_loss": 0.0,
            "profit_factor": 0.0, "avg_win": 0.0, "avg_loss": 0.0,
            "expectancy_usd": 0.0, "expectancy_r": 0.0, "total_r": 0.0,
            "max_dd_usd": 0.0, "max_dd_r": 0.0, "avg_hold_min": 0.0,
            "halted_trades": 0,
        }
    wins = [t for t in trades if t["pnl"] > 0]
    losses = [t for t in trades if t["pnl"] <= 0]
    gross_profit = sum(t["pnl"] for t in wins)
    gross_loss = abs(sum(t["pnl"] for t in losses))
    net_pnl = sum(t["pnl"] for t in trades)
    total_r = sum(t["r_mult"] for t in trades)

    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    eq_r = 0.0
    peak_r = 0.0
    max_dd_r = 0.0
    for t in sorted(trades, key=lambda x: (x["date"], x["entry_t"])):
        eq += t["pnl"]
        if eq > peak:
            peak = eq
        max_dd = max(max_dd, peak - eq)
        eq_r += t["r_mult"]
        if eq_r > peak_r:
            peak_r = eq_r
        max_dd_r = max(max_dd_r, peak_r - eq_r)

    pf = (gross_profit / gross_loss) if gross_loss > 0 else (99.9 if gross_profit > 0 else 0.0)
    return {
        "trades": n,
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": round(len(wins) / n * 100.0, 2),
        "net_pnl": round(net_pnl, 2),
        "gross_profit": round(gross_profit, 2),
        "gross_loss": round(gross_loss, 2),
        "profit_factor": round(pf, 2),
        "avg_win": round(gross_profit / len(wins), 2) if wins else 0.0,
        "avg_loss": round(-gross_loss / len(losses), 2) if losses else 0.0,
        "expectancy_usd": round(net_pnl / n, 2),
        "expectancy_r": round(total_r / n, 3),
        "total_r": round(total_r, 2),
        "max_dd_usd": round(max_dd, 2),
        "max_dd_r": round(max_dd_r, 2),
        "avg_hold_min": round(sum(t["hold_min"] for t in trades) / n, 1),
        "halted_trades": sum(1 for t in trades if t["halted_count"] > 0),
    }


def _load_known_reference(cache_dir: Path) -> tuple[dict[str, str], dict[str, float]]:
    types: dict[str, str] = {}
    floats: dict[str, float] = {}
    type_files = sorted(cache_dir.glob("types_*.json"))
    if type_files:
        try:
            types = json.loads(type_files[-1].read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            pass
    float_files = sorted(cache_dir.glob("float_*.json"))
    if float_files:
        try:
            floats = json.loads(float_files[-1].read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            pass
    return types, floats


async def _fetch_json(
    client: httpx.AsyncClient, url: str, params: dict, sem: asyncio.Semaphore
) -> Optional[dict]:
    async with sem:
        for attempt in range(5):
            try:
                r = await client.get(url, params=params)
                if r.status_code == 429:
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                if r.status_code >= 500:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                if r.status_code in (403, 404):
                    return None
                r.raise_for_status()
                return r.json()
            except (httpx.TransportError, httpx.HTTPStatusError):
                if attempt == 4:
                    return None
                await asyncio.sleep(1.0 * (attempt + 1))
    return None


async def fetch_all_daily(
    settings: Settings, start: date, end: date, out_dir: Path
) -> list[str]:
    out_dir.mkdir(parents=True, exist_ok=True)
    weekdays = []
    d = start
    while d <= end:
        if d.weekday() < 5:
            weekdays.append(d.isoformat())
        d += timedelta(days=1)

    missing = [ds for ds in weekdays if not (out_dir / f"{ds}.json").exists()]
    print(f"[daily] {len(weekdays)} weekdays in range, {len(missing)} to download", flush=True)

    if missing:
        sem = asyncio.Semaphore(25)
        done = 0
        t0 = time.monotonic()
        async with httpx.AsyncClient(
            headers={"Authorization": f"Bearer {settings.api_key}"},
            timeout=30.0,
            limits=httpx.Limits(max_connections=30),
        ) as client:
            async def worker(ds: str):
                nonlocal done
                url = f"{settings.rest_url.rstrip('/')}/v2/aggs/grouped/locale/us/market/stocks/{ds}"
                data = await _fetch_json(client, url, {"adjusted": "false"}, sem)
                compact = {}
                if data:
                    for r in data.get("results") or []:
                        t = r.get("T")
                        if not t:
                            continue
                        compact[t] = [r.get("o", 0), r.get("h", 0), r.get("l", 0), r.get("c", 0), r.get("v", 0)]
                (out_dir / f"{ds}.json").write_text(json.dumps(compact), encoding="utf-8")
                done += 1
                if done % 100 == 0 or done == len(missing):
                    elapsed = time.monotonic() - t0
                    print(f"[daily] {done}/{len(missing)} ({elapsed:.1f}s)", flush=True)

            await asyncio.gather(*(worker(ds) for ds in missing))

    trading_days = []
    for ds in weekdays:
        p = out_dir / f"{ds}.json"
        if p.exists() and p.stat().st_size > 10:
            trading_days.append(ds)
    return trading_days


def find_candidates(
    trading_days: list[str],
    daily_dir: Path,
    known_types: dict[str, str],
    known_floats: dict[str, float],
    cfg: ScanSettings,
    eval_start: str,
) -> list[dict]:
    """Roll through unadjusted daily bars sequentially to pick Scanner 2 candidates."""
    vol_hist: dict[str, deque] = defaultdict(lambda: deque(maxlen=20))
    prev_close: dict[str, float] = {}
    candidates: list[dict] = []

    for ds in trading_days:
        rows = json.loads((daily_dir / f"{ds}.json").read_text(encoding="utf-8"))
        for sym, vals in rows.items():
            o, h, l, c, v = vals
            if c <= 0 or h <= 0 or v <= 0:
                continue
            pc = prev_close.get(sym, 0.0)
            vh = vol_hist[sym]
            avg_v = (sum(vh) / len(vh)) if len(vh) >= 5 else 0.0

            if ds >= eval_start and pc > 0 and avg_v > 0:
                if is_common_candidate(sym, known_types):
                    flt = known_floats.get(sym)
                    if flt is None or flt <= cfg.hod_max_float:
                        # Skip classic overnight reverse-split artifacts (flat gap up)
                        is_rsplit = (o / pc > 3.5) and (o > 0 and h / o < 1.05)
                        if not is_rsplit:
                            in_band = (h >= cfg.rvol_scan_min_price and l <= cfg.rvol_scan_max_price
                                       and (1.0 <= o <= 22.0 or 1.0 <= c <= 25.0))
                            peak_chg = (h / pc - 1.0) * 100.0
                            rvol_d = v / avg_v
                            if (
                                in_band
                                and peak_chg >= cfg.rvol_scan_min_chg_pct
                                and v >= cfg.rvol_scan_min_volume
                                and rvol_d >= cfg.rvol_scan_min_rvol
                            ):
                                candidates.append({
                                    "date": ds,
                                    "sym": sym,
                                    "prev_close": pc,
                                    "avg_vol": avg_v,
                                    "day_high": h,
                                    "day_vol": v,
                                    "peak_chg": round(peak_chg, 1),
                                    "rvol_day": round(rvol_d, 1),
                                })
            prev_close[sym] = c
            vh.append(v)

    return candidates


async def fetch_all_m1(
    settings: Settings, candidates: list[dict], m1_dir: Path
) -> None:
    missing = []
    for c in candidates:
        p = m1_dir / c["date"] / f"{c['sym']}.json"
        if not p.exists():
            missing.append(c)
    print(f"[m1] {len(candidates)} candidate symbol-days, {len(missing)} to download", flush=True)
    if not missing:
        return

    sem = asyncio.Semaphore(35)
    done = 0
    t0 = time.monotonic()
    async with httpx.AsyncClient(
        headers={"Authorization": f"Bearer {settings.api_key}"},
        timeout=30.0,
        limits=httpx.Limits(max_connections=40),
    ) as client:
        async def worker(c: dict):
            nonlocal done
            day_folder = m1_dir / c["date"]
            day_folder.mkdir(parents=True, exist_ok=True)
            url = f"{settings.rest_url.rstrip('/')}/v2/aggs/ticker/{c['sym']}/range/1/minute/{c['date']}/{c['date']}"
            data = await _fetch_json(
                client, url, {"adjusted": "false", "sort": "asc", "limit": 50000}, sem
            )
            bars = []
            if data:
                for r in data.get("results") or []:
                    t_ms = r.get("t", 0)
                    _, m = et_parts(t_ms)
                    if m < PM_START or m > RTH_CLOSE:
                        continue
                    bars.append([t_ms, r.get("o", 0), r.get("h", 0), r.get("l", 0), r.get("c", 0), r.get("v", 0)])
            (day_folder / f"{c['sym']}.json").write_text(json.dumps(bars), encoding="utf-8")
            done += 1
            if done % 250 == 0 or done == len(missing):
                elapsed = time.monotonic() - t0
                rate = done / max(0.1, elapsed)
                eta = (len(missing) - done) / max(0.1, rate)
                print(f"[m1] {done}/{len(missing)} ({rate:.1f}/s, ETA {eta:.0f}s)", flush=True)

        await asyncio.gather(*(worker(c) for c in missing))


def _svg_equity_curve(trades: list[dict]) -> str:
    if not trades:
        return "<p>No trades</p>"
    sorted_t = sorted(trades, key=lambda x: (x["date"], x["entry_t"]))
    pts = [0.0]
    eq = 0.0
    for t in sorted_t:
        eq += t["pnl"]
        pts.append(eq)
    w, h, padL, padR, padT, padB = 820, 250, 66, 18, 18, 30
    pw, ph = w - padL - padR, h - padT - padB
    y_min, y_max = min(pts), max(pts)
    if y_max == y_min:
        y_max += 1
        y_min -= 1
    pad_y = (y_max - y_min) * 0.1
    y_min -= pad_y
    y_max += pad_y

    def x_of(i):
        return padL + (i / max(1, len(pts) - 1)) * pw

    def y_of(v):
        return padT + (1.0 - (v - y_min) / (y_max - y_min)) * ph

    poly = " ".join(f"{x_of(i):.1f},{y_of(v):.1f}" for i, v in enumerate(pts))
    y0 = y_of(0.0)
    color = "#22c55e" if pts[-1] >= 0 else "#ef4444"
    area = f"{x_of(0):.1f},{y0:.1f} {poly} {x_of(len(pts)-1):.1f},{y0:.1f}"
    grid = []
    for k in range(5):
        val = y_min + (y_max - y_min) * (k / 4)
        yv = y_of(val)
        grid.append(f'<line x1="{padL}" y1="{yv:.1f}" x2="{w-padR}" y2="{yv:.1f}" stroke="#142236"/>')
        grid.append(f'<text x="{padL-8}" y="{yv+3.5:.1f}" fill="#6f85a3" font-family="ui-monospace,Consolas,monospace" font-size="10" text-anchor="end">${val:,.0f}</text>')
    start_lbl = sorted_t[0]["date"]
    mid_lbl = sorted_t[len(sorted_t)//2]["date"]
    end_lbl = sorted_t[-1]["date"]
    return (
        f'<svg viewBox="0 0 {w} {h}" role="img" aria-label="5-year equity curve">'
        f'<rect width="{w}" height="{h}" fill="#060e19"/>'
        f'{"".join(grid)}'
        f'<line x1="{padL}" y1="{y0:.1f}" x2="{w-padR}" y2="{y0:.1f}" stroke="#334155" stroke-dasharray="4 3"/>'
        f'<polygon points="{area}" fill="{color}" fill-opacity="0.11"/>'
        f'<polyline points="{poly}" fill="none" stroke="{color}" stroke-width="2"/>'
        f'<text x="{padL}" y="{h-8}" fill="#6f85a3" font-family="ui-monospace,Consolas,monospace" font-size="10">{start_lbl}</text>'
        f'<text x="{padL+pw/2:.1f}" y="{h-8}" fill="#6f85a3" font-family="ui-monospace,Consolas,monospace" font-size="10" text-anchor="middle">{mid_lbl}</text>'
        f'<text x="{w-padR}" y="{h-8}" fill="#6f85a3" font-family="ui-monospace,Consolas,monospace" font-size="10" text-anchor="end">{end_lbl}</text>'
        f'</svg>'
    )


def _svg_yearly_bars(by_year: dict[str, dict]) -> str:
    years = sorted(by_year.keys())
    if not years:
        return "<p>No yearly data</p>"
    w, h, padL, padR, padT, padB = 560, 220, 62, 16, 22, 30
    pw, ph = w - padL - padR, h - padT - padB
    vals = [by_year[y]["net_pnl"] for y in years]
    max_abs = max(abs(v) for v in vals) or 1.0
    max_abs *= 1.18
    y0 = padT + ph / 2.0
    bw = min(64, (pw / max(1, len(years))) * 0.56)
    parts = [f'<rect width="{w}" height="{h}" fill="#060e19"/>']
    parts.append(f'<line x1="{padL}" y1="{y0:.1f}" x2="{w-padR}" y2="{y0:.1f}" stroke="#334155"/>')
    for i, yr in enumerate(years):
        v = by_year[yr]["net_pnl"]
        cx = padL + (i + 0.5) * (pw / len(years))
        bh = (abs(v) / max_abs) * (ph / 2.0)
        by = y0 - bh if v >= 0 else y0
        col = "#22c55e" if v >= 0 else "#ef4444"
        parts.append(f'<rect x="{cx-bw/2:.1f}" y="{by:.1f}" width="{bw:.1f}" height="{max(2, bh):.1f}" rx="3" fill="{col}"/>')
        ly = by - 5 if v >= 0 else by + bh + 12
        parts.append(f'<text x="{cx:.1f}" y="{ly:.1f}" fill="{col}" font-family="ui-monospace,Consolas,monospace" font-size="10" font-weight="700" text-anchor="middle">${v:,.0f}</text>')
        parts.append(f'<text x="{cx:.1f}" y="{h-9}" fill="#8ea3bf" font-family="ui-monospace,Consolas,monospace" font-size="11" text-anchor="middle">{yr}</text>')
    return f'<svg viewBox="0 0 {w} {h}" role="img" aria-label="Yearly net PnL chart">{"".join(parts)}</svg>'


def generate_html_report(report: dict, base_trades: list[dict], out_path: Path) -> None:
    meta = report["meta"]
    primary = report["primary"]
    s = primary["summary"]
    pnl_cls = "pos" if s["net_pnl"] >= 0 else "neg"
    pf_cls = "pos" if s["profit_factor"] >= 1.2 else ("warn" if s["profit_factor"] >= 1.0 else "neg")

    def tr_rows(rows_dict: dict[str, dict], label_hdr: str) -> str:
        out = []
        for k, v in rows_dict.items():
            cls = "pos" if v["net_pnl"] >= 0 else "neg"
            out.append(
                f'<tr><td class="mono"><strong>{html.escape(str(k))}</strong></td>'
                f'<td>{v["trades"]}</td><td>{v["win_rate"]:.1f}%</td>'
                f'<td>{v["profit_factor"]:.2f}</td>'
                f'<td class="{cls}">${v["net_pnl"]:,.2f}</td>'
                f'<td class="{cls}">{v["expectancy_r"]:+.3f}R</td>'
                f'<td>${v["max_dd_usd"]:,.2f}</td></tr>'
            )
        return "".join(out)

    slip_rows = []
    for row in report["slippage_sweep"]:
        st = row["summary"]
        cls = "pos" if st["net_pnl"] >= 0 else "neg"
        mark = ' style="background:rgba(34,211,238,.09)"' if "Baseline" in row["label"] else ""
        slip_rows.append(
            f'<tr{mark}><td><strong>{html.escape(row["label"])}</strong></td>'
            f'<td>{st["trades"]}</td><td>{st["win_rate"]:.1f}%</td>'
            f'<td>{st["profit_factor"]:.2f}</td>'
            f'<td class="{cls}">${st["net_pnl"]:,.2f}</td>'
            f'<td class="{cls}">{st["expectancy_r"]:+.3f}R</td>'
            f'<td>${st["max_dd_usd"]:,.2f}</td></tr>'
        )

    exit_rows = []
    for label, st in report["exit_comparison"].items():
        cls = "pos" if st["net_pnl"] >= 0 else "neg"
        exit_rows.append(
            f'<tr><td><strong>{html.escape(label)}</strong></td>'
            f'<td>{st["trades"]}</td><td>{st["win_rate"]:.1f}%</td>'
            f'<td>{st["profit_factor"]:.2f}</td>'
            f'<td class="{cls}">${st["net_pnl"]:,.2f}</td>'
            f'<td class="{cls}">{st["expectancy_r"]:+.3f}R</td>'
            f'<td>${st["max_dd_usd"]:,.2f}</td></tr>'
        )

    reason_rows = "".join(
        f'<tr><td class="mono"><strong>{html.escape(k)}</strong></td>'
        f'<td>{v["trades"]}</td><td>{v["win_rate"]:.1f}%</td>'
        f'<td class="{"pos" if v["net_pnl"]>=0 else "neg"}">${v["net_pnl"]:,.2f}</td>'
        f'<td class="{"pos" if v["expectancy_r"]>=0 else "neg"}">{v["expectancy_r"]:+.3f}R</td></tr>'
        for k, v in primary["by_exit_reason"].items()
    )

    def trade_table(items: list[dict]) -> str:
        return "".join(
            f'<tr><td class="mono">{t["date"]}</td><td class="mono"><strong>{t["sym"]}</strong></td>'
            f'<td>{t["grade"]}</td><td class="mono">${t["entry"]:.2f}</td>'
            f'<td class="mono">${t["exit"]:.2f}</td><td>{t["shares"]}</td>'
            f'<td class="mono">{t["exit_reason"]}</td>'
            f'<td class="{"pos" if t["pnl"]>=0 else "neg"}">${t["pnl"]:+,.2f} ({t["r_mult"]:+.2f}R)</td></tr>'
            for t in items
        )

    top_wins = sorted(base_trades, key=lambda x: -x["pnl"])[:10]
    top_losses = sorted(base_trades, key=lambda x: x["pnl"])[:10]
    eq_svg = _svg_equity_curve(base_trades)
    yr_svg = _svg_yearly_bars(primary["by_year"])

    doc = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>5-Year Backtest Report — Small Float Momentum</title>
<style>
:root{{
  --bg:#060e19;--panel:#0b1625;--panel2:#0f1e32;--head:#12243b;--line:#1c2d45;
  --text:#e8f0fa;--dim:#8ea3bf;--muted:#5c7290;
  --cyan:#22d3ee;--up:#22c55e;--down:#ef4444;--amber:#f59e0b;
  --mono:ui-monospace,"Cascadia Mono","SF Mono",Consolas,monospace;
  --sans:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;
}}
*{{box-sizing:border-box}}
html,body{{margin:0;padding:0;overflow-x:clip;background:var(--bg);color:var(--text);font:14.5px/1.55 var(--sans)}}
.wrap{{max-width:1160px;margin:0 auto;padding:24px 20px 60px}}
header{{border-bottom:1px solid var(--line);padding-bottom:20px;margin-bottom:24px}}
.tag{{display:inline-block;font:600 11.5px var(--mono);color:var(--cyan);background:rgba(34,211,238,.12);border:1px solid rgba(34,211,238,.35);padding:3px 9px;border-radius:99px}}
h1{{font-size:clamp(26px,3.6vw,38px);margin:10px 0 8px;letter-spacing:-.02em}}
h2{{font-size:20px;margin:28px 0 10px}}
p{{color:var(--dim);margin:0 0 12px;max-width:78ch}}
a{{color:var(--cyan);text-decoration:none}} a:hover{{text-decoration:underline}}
.kpis{{display:grid;gap:12px;grid-template-columns:repeat(auto-fit,minmax(165px,1fr));margin:18px 0 24px}}
.kpi{{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:13px 15px}}
.kpi .k{{font-size:11.5px;color:var(--dim)}}
.kpi .v{{font:700 22px var(--mono);margin-top:3px}}
.pos{{color:var(--up)}} .neg{{color:var(--down)}} .warn{{color:var(--amber)}}
.card{{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px;margin-bottom:16px}}
.grid-2{{display:grid;gap:16px;grid-template-columns:minmax(0,1.25fr) minmax(0,.85fr)}}
.grid-eq{{display:grid;gap:16px;grid-template-columns:minmax(0,1fr) minmax(0,1fr)}}
@media (max-width:980px){{.grid-2,.grid-eq{{grid-template-columns:minmax(0,1fr)}}}}
.tbl-wrap{{overflow-x:auto;border:1px solid var(--line);border-radius:10px;background:var(--panel)}}
table{{width:100%;border-collapse:collapse;font-size:12.5px}}
th{{text-align:left;padding:9px 10px;background:var(--head);color:var(--dim);font-size:11px;border-bottom:1px solid var(--line);white-space:nowrap}}
td{{padding:7.5px 10px;border-bottom:1px solid #142236;color:var(--dim);white-space:nowrap}}
tr:last-child td{{border-bottom:0}}
td.mono{{font-family:var(--mono);font-size:12px;color:var(--text)}}
.note{{border-color:rgba(245,158,11,.42);background:rgba(245,158,11,.06)}}
svg{{display:block;width:100%;height:auto;border-radius:8px;border:1px solid var(--line)}}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <span class="tag">Unadjusted 1-Minute Bars · {meta["start"]} to {meta["end"]}</span>
    <h1>5-Year Backtest Report — Small Float Momentum</h1>
    <p>
      Lookahead-free replay of <code>app/indicator.py</code> using the <strong>Indicator Halt Trail</strong>
      exit rule (<code>$50</code> fixed risk/trade) with realistic low-float momentum slippage
      (<strong>0.50% per side baseline, 1.50% halt-reopen gap slippage</strong>).
      <a href="index.html">← Back to Project Overview</a>
    </p>
  </header>

  <div class="kpis">
    <div class="kpi"><div class="k">Total Trades</div><div class="v">{s["trades"]:,}</div></div>
    <div class="kpi"><div class="k">Win Rate</div><div class="v">{s["win_rate"]:.1f}%</div></div>
    <div class="kpi"><div class="k">Profit Factor</div><div class="v {pf_cls}">{s["profit_factor"]:.2f}</div></div>
    <div class="kpi"><div class="k">Net P&amp;L ($50/R)</div><div class="v {pnl_cls}">${s["net_pnl"]:,.2f}</div></div>
    <div class="kpi"><div class="k">Expectancy / Trade</div><div class="v {pnl_cls}">{s["expectancy_r"]:+.3f}R</div></div>
    <div class="kpi"><div class="k">Max Drawdown</div><div class="v neg">${s["max_dd_usd"]:,.2f}</div></div>
  </div>

  <div class="grid-2">
    <div class="card"><h3 style="margin:0 0 10px">Cumulative Equity Curve (Baseline 0.50% Slippage)</h3>{eq_svg}</div>
    <div class="card"><h3 style="margin:0 0 10px">Net P&amp;L by Year</h3>{yr_svg}</div>
  </div>

  <h2>Slippage Sensitivity Sweep (Halt Trail Exit)</h2>
  <p>Low-float momentum stocks experience wide spreads and rapid fills around breakout candles and halt reopens. Compare net performance across five slippage assumptions:</p>
  <div class="tbl-wrap">
    <table><thead><tr><th>Slippage Scenario</th><th>Trades</th><th>Win %</th><th>PF</th><th>Net P&amp;L</th><th>Exp (R)</th><th>Max DD</th></tr></thead>
    <tbody>{"".join(slip_rows)}</tbody></table>
  </div>

  <h2>Exit Rule Comparison (0.50% Baseline Slippage)</h2>
  <div class="tbl-wrap">
    <table><thead><tr><th>Exit Rule</th><th>Trades</th><th>Win %</th><th>PF</th><th>Net P&amp;L</th><th>Exp (R)</th><th>Max DD</th></tr></thead>
    <tbody>{"".join(exit_rows)}</tbody></table>
  </div>

  <div class="grid-eq" style="margin-top:20px">
    <div>
      <h2>Yearly Breakdown</h2>
      <div class="tbl-wrap">
        <table><thead><tr><th>Year</th><th>Trades</th><th>Win %</th><th>PF</th><th>Net P&amp;L</th><th>Exp (R)</th><th>Max DD</th></tr></thead>
        <tbody>{tr_rows(primary["by_year"], "Year")}</tbody></table>
      </div>
    </div>
    <div>
      <h2>By Breakout Grade</h2>
      <div class="tbl-wrap">
        <table><thead><tr><th>Grade</th><th>Trades</th><th>Win %</th><th>PF</th><th>Net P&amp;L</th><th>Exp (R)</th><th>Max DD</th></tr></thead>
        <tbody>{tr_rows(primary["by_grade"], "Grade")}</tbody></table>
      </div>
    </div>
  </div>

  <h2>By Exit Reason (Baseline Halt Trail)</h2>
  <div class="tbl-wrap">
    <table><thead><tr><th>Exit Reason</th><th>Trades</th><th>Win %</th><th>Net P&amp;L</th><th>Exp (R)</th></tr></thead>
    <tbody>{reason_rows}</tbody></table>
  </div>

  <div style="margin-top:20px">
    <h2>Top 10 Winners</h2>
    <div class="tbl-wrap">
      <table><thead><tr><th>Date</th><th>Sym</th><th>Gr</th><th>Entry</th><th>Exit</th><th>Sh</th><th>Reason</th><th>P&amp;L</th></tr></thead>
      <tbody>{trade_table(top_wins)}</tbody></table>
    </div>
  </div>
  <div style="margin-top:20px">
    <h2>Top 10 Losers</h2>
    <div class="tbl-wrap">
      <table><thead><tr><th>Date</th><th>Sym</th><th>Gr</th><th>Entry</th><th>Exit</th><th>Sh</th><th>Reason</th><th>P&amp;L</th></tr></thead>
      <tbody>{trade_table(top_losses)}</tbody></table>
    </div>
  </div>

  <div class="card note" style="margin-top:24px">
    <h3 style="margin:0 0 8px;color:var(--amber)">Dataset Coverage &amp; Honest Methodology Caveats</h3>
    <p style="font-size:13px;margin:0">
      Scanned <strong>{meta["trading_days"]:,} trading days</strong> ({meta["start"]} → {meta["end"]}),
      evaluating <strong>{meta["candidates"]:,}</strong> Scanner 2 momentum symbol-days (unadjusted 1-min bars).
      <strong>Known caveats:</strong> (1) Historical point-in-time free float isn't available retroactively from Massive, so current float
      (when known &gt;50M) is filtered out while unknown/delisted small-caps pass — matching <code>HOD_ALLOW_UNKNOWN_FLOAT=true</code>.
      (2) Historical LULD halts are inferred from 1-minute bar time gaps (≥4 min pause + rapid ≥18%/9% surge during RTH), not raw SIP LULD tick messages.
      (3) Intra-bar stop checks run conservatively before profit targets/halts, and halt-reopen gap-downs fill at the reopen bar's open minus halt slippage.
    </p>
  </div>
</div>
</body>
</html>
"""
    out_path.write_text(doc, encoding="utf-8")


async def run_backtest(start_str: str, end_str: str, risk_budget: float, out_report: Path) -> None:
    settings = Settings()
    if not settings.api_key:
        raise RuntimeError("MASSIVE_API_KEY is required for historical 5-year backtesting.")
    cfg = settings.scan
    bt_dir = settings.cache_dir / "backtest"
    daily_dir = bt_dir / "daily"
    m1_dir = bt_dir / "m1"
    bt_dir.mkdir(parents=True, exist_ok=True)

    # Fetch 25 extra calendar days before start for rolling 20-day avg volume warmup when possible
    start_d = date.fromisoformat(start_str)
    end_d = date.fromisoformat(end_str)

    trading_days = await fetch_all_daily(settings, start_d, end_d, daily_dir)
    print(f"[daily] {len(trading_days)} valid trading days ready", flush=True)

    known_types, known_floats = _load_known_reference(settings.cache_dir)
    candidates = find_candidates(trading_days, daily_dir, known_types, known_floats, cfg, start_str)
    print(f"[scan] {len(candidates)} qualifying Scanner 2 candidate symbol-days found", flush=True)

    await fetch_all_m1(settings, candidates, m1_dir)

    # Preload & simulate once per symbol-day
    print("[sim] Running lookahead-free simulations across slippage grid & exit rules...", flush=True)
    slip_trades: dict[str, list[dict]] = {lbl: [] for _, _, lbl in SLIPPAGE_GRID}
    exit_trades: dict[str, list[dict]] = {
        "Halt Trail (Primary)": [],
        "Halt Trail + VWAP Exit": [],
        "Fixed 2R Target": [],
    }

    t0 = time.monotonic()
    processed = 0
    for c in candidates:
        p = m1_dir / c["date"] / f"{c['sym']}.json"
        if not p.exists():
            continue
        raw = json.loads(p.read_text(encoding="utf-8"))
        if len(raw) < cfg.base_min_bars:
            continue
        bars = [
            {"t": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5]}
            for r in raw
        ]
        vwaps = compute_vwap_series(bars)
        ind = detect_bases_and_breakouts(bars, vwaps, 0.0, [], cfg)
        if not ind["breakouts"]:
            processed += 1
            continue
        halt_map = detect_luld_halts_from_bars(bars)
        pre = (vwaps, ind["breakouts"], halt_map)

        for slip_p, h_slip_p, lbl in SLIPPAGE_GRID:
            slip_trades[lbl].extend(
                simulate_symbol_day(
                    c["sym"], c["date"], bars, c["prev_close"], c["avg_vol"],
                    cfg, risk_budget=risk_budget, slip_pct=slip_p, halt_slip_pct=h_slip_p,
                    exit_mode="halt_trail", _precomputed=pre,
                )
            )

        base_slip, base_hslip = 0.0050, 0.0150
        exit_trades["Halt Trail (Primary)"] = slip_trades[SLIPPAGE_GRID[2][2]]
        exit_trades["Halt Trail + VWAP Exit"].extend(
            simulate_symbol_day(
                c["sym"], c["date"], bars, c["prev_close"], c["avg_vol"],
                cfg, risk_budget=risk_budget, slip_pct=base_slip, halt_slip_pct=base_hslip,
                exit_mode="halt_trail_vwap", _precomputed=pre,
            )
        )
        exit_trades["Fixed 2R Target"].extend(
            simulate_symbol_day(
                c["sym"], c["date"], bars, c["prev_close"], c["avg_vol"],
                cfg, risk_budget=risk_budget, slip_pct=base_slip, halt_slip_pct=base_hslip,
                exit_mode="fixed_2r", _precomputed=pre,
            )
        )
        processed += 1
        if processed % 1000 == 0:
            print(f"[sim] {processed}/{len(candidates)} symbol-days ({time.monotonic()-t0:.1f}s)", flush=True)

    base_label = SLIPPAGE_GRID[2][2]
    base_trades = slip_trades[base_label]

    by_year_groups: dict[str, list[dict]] = defaultdict(list)
    by_grade_groups: dict[str, list[dict]] = defaultdict(list)
    by_reason_groups: dict[str, list[dict]] = defaultdict(list)
    for t in base_trades:
        by_year_groups[t["year"]].append(t)
        by_grade_groups[t["grade"]].append(t)
        by_reason_groups[t["exit_reason"]].append(t)

    report = {
        "meta": {
            "start": trading_days[0] if trading_days else start_str,
            "end": trading_days[-1] if trading_days else end_str,
            "trading_days": len(trading_days),
            "candidates": len(candidates),
            "risk_budget": risk_budget,
            "baseline_slip_pct": 0.50,
            "baseline_halt_slip_pct": 1.50,
        },
        "primary": {
            "label": base_label,
            "summary": summarize_trades(base_trades),
            "by_year": {k: summarize_trades(v) for k, v in sorted(by_year_groups.items())},
            "by_grade": {k: summarize_trades(v) for k, v in sorted(by_grade_groups.items())},
            "by_exit_reason": {k: summarize_trades(v) for k, v in sorted(by_reason_groups.items())},
        },
        "slippage_sweep": [
            {"label": lbl, "slip_pct": sp * 100, "halt_slip_pct": hp * 100, "summary": summarize_trades(slip_trades[lbl])}
            for sp, hp, lbl in SLIPPAGE_GRID
        ],
        "exit_comparison": {k: summarize_trades(v) for k, v in exit_trades.items()},
    }

    (bt_dir / "results_5y.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    csv_path = bt_dir / "trades_5y.csv"
    if base_trades:
        with csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(base_trades[0].keys()))
            writer.writeheader()
            writer.writerows(sorted(base_trades, key=lambda x: (x["date"], x["entry_t"])))

    generate_html_report(report, base_trades, out_report)
    print(f"[done] Results saved to {bt_dir / 'results_5y.json'} and {out_report}", flush=True)
    print(json.dumps(report["primary"]["summary"], indent=2), flush=True)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2021-12-29")
    p.add_argument("--end", default="2026-12-28")
    p.add_argument("--risk", type=float, default=50.0)
    p.add_argument("--report", default=str(ROOT / "docs" / "backtest.html"))
    args = p.parse_args()
    asyncio.run(run_backtest(args.start, args.end, args.risk, Path(args.report)))


if __name__ == "__main__":
    main()
