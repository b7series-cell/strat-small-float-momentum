"""Pure Low-Float Momentum indicator logic (no network, no wall clock).

Implements the SMB Capital setup from the strategy video:
  1. Session VWAP (typical price weighted by volume)
  2. Tight consolidation base holding above VWAP near session high
     with declining volume
  3. Volume-confirmed breakout above the consolidation high with
     defined entry, stop, risk/share, 2R/3R targets, and position size
  4. Upside LULD halt trailing stop (halt price - tick offset)
"""
from __future__ import annotations

from typing import Optional

from .config import ScanSettings


def compute_vwap_series(bars: list[dict]) -> list[float]:
    """Return cumulative session VWAP aligned 1:1 with `bars`."""
    vwaps: list[float] = []
    cum_pv = 0.0
    cum_v = 0.0
    for b in bars:
        tp = (b["h"] + b["l"] + b["c"]) / 3.0
        v = b.get("v", 0.0)
        cum_pv += tp * v
        cum_v += v
        vwaps.append(cum_pv / cum_v if cum_v > 0 else b["c"])
    return vwaps


def aggregate_bars(bars: list[dict], tf_minutes: int) -> list[dict]:
    """Aggregate 1-minute bars `{t, o, h, l, c, v}` into `tf_minutes` bars."""
    if tf_minutes <= 1 or not bars:
        return [dict(b) for b in bars]
    bucket_ms = tf_minutes * 60_000
    out: list[dict] = []
    cur_bucket: Optional[int] = None
    cur: Optional[dict] = None
    for b in bars:
        bk = (b["t"] // bucket_ms) * bucket_ms
        if bk != cur_bucket:
            cur_bucket = bk
            cur = {
                "t": bk,
                "o": b["o"],
                "h": b["h"],
                "l": b["l"],
                "c": b["c"],
                "v": b.get("v", 0.0),
            }
            out.append(cur)
        else:
            assert cur is not None
            cur["h"] = max(cur["h"], b["h"])
            cur["l"] = min(cur["l"], b["l"])
            cur["c"] = b["c"]
            cur["v"] += b.get("v", 0.0)
    return out


def position_size(entry: float, stop: float, risk_budget: float) -> dict:
    """Compute share size and R targets for a fixed dollar risk budget."""
    budget = max(0.0, float(risk_budget or 0.0))
    risk_per_share = max(0.01, round(entry - stop, 4)) if entry > 0 else 0.01
    exact_shares = budget / risk_per_share if risk_per_share > 0 else 0.0
    shares = int(exact_shares)
    return {
        "entry": round(entry, 4),
        "stop": round(stop, 4),
        "risk_budget": round(budget, 2),
        "risk_per_share": round(risk_per_share, 4),
        "risk_pct": round((risk_per_share / entry * 100.0) if entry > 0 else 0.0, 2),
        "shares": shares,
        "exact_shares": round(exact_shares, 1),
        "position_value": round(shares * entry, 2),
        "target_2r": round(entry + 2.0 * risk_per_share, 4),
        "target_3r": round(entry + 3.0 * risk_per_share, 4),
    }


def _evaluate_window(
    bars: list[dict],
    vwaps: list[dict] | list[float],
    i: int,
    j: int,
    running_high: float,
    cfg: ScanSettings,
) -> Optional[dict]:
    """Validate whether closed bars `[i..j]` inclusive form a tight consolidation base."""
    length = j - i + 1
    if length < cfg.base_min_bars or length > cfg.base_max_bars:
        return None

    window = bars[i : j + 1]
    range_high = max(b["h"] for b in window)
    range_low = min(b["l"] for b in window)
    if range_low <= 0:
        return None

    range_pct = (range_high - range_low) / range_low * 100.0
    if range_pct > cfg.base_max_range_pct:
        return None

    # Holding above VWAP (allows tiny wicks touching VWAP without breaking structure)
    w_vwaps = vwaps[i : j + 1]
    above_count = sum(1 for k, b in enumerate(window) if b["c"] >= w_vwaps[k])
    vwap_hold_pct = above_count / length * 100.0
    if vwap_hold_pct < cfg.base_min_vwap_hold_pct:
        return None
    if any(window[k]["c"] < w_vwaps[k] for k in range(-3, 0)):
        return None
    if range_low < min(w_vwaps) * 0.985:
        return None

    # Near session high
    if running_high > 0:
        dist_hod_pct = (running_high - range_high) / running_high * 100.0
        if dist_hod_pct > cfg.nh_max_dist_hod_pct:
            return None
    else:
        dist_hod_pct = 0.0

    # Declining volume during consolidation
    vols = [b.get("v", 0.0) for b in window]
    avg_vol = sum(vols) / length
    if avg_vol <= 0:
        return None

    mid = length // 2
    first_half = vols[:mid]
    second_half = vols[mid:]
    avg_v1 = sum(first_half) / len(first_half) if first_half else 0.0
    avg_v2 = sum(second_half) / len(second_half) if second_half else 0.0
    if avg_v1 <= 0:
        return None

    intra_ratio = avg_v2 / avg_v1
    pre_start = max(0, i - 5)
    pre_vols = [bars[k].get("v", 0.0) for k in range(pre_start, i)]
    pre_avg_vol = sum(pre_vols) / len(pre_vols) if pre_vols else 0.0
    pre_ratio = (avg_vol / pre_avg_vol) if pre_avg_vol > 0 else 1.0

    vol_ok = (intra_ratio <= cfg.base_vol_decline_max_ratio) or (
        pre_avg_vol > 0 and pre_ratio <= 0.70
    )
    if not vol_ok:
        return None

    best_ratio = min(intra_ratio, pre_ratio) if pre_avg_vol > 0 else intra_ratio
    vol_decline_pct = round(max(0.0, (1.0 - best_ratio) * 100.0), 1)

    return {
        "start_idx": i,
        "end_idx": j,
        "start_t": window[0]["t"],
        "end_t": window[-1]["t"],
        "bars": length,
        "range_high": round(range_high, 4),
        "range_low": round(range_low, 4),
        "range_pct": round(range_pct, 2),
        "avg_vol": round(avg_vol, 1),
        "vol_first_half": round(avg_v1, 1),
        "vol_second_half": round(avg_v2, 1),
        "vol_decline_pct": vol_decline_pct,
        "vwap_hold_pct": round(vwap_hold_pct, 1),
        "dist_hod_pct": round(dist_hod_pct, 2),
    }


def _find_longest_base_ending_at(
    bars: list[dict],
    vwaps: list[float],
    j: int,
    min_start_idx: int,
    running_high: float,
    cfg: ScanSettings,
) -> Optional[dict]:
    earliest = max(min_start_idx, j - cfg.base_max_bars + 1)
    latest = j - cfg.base_min_bars + 1
    if latest < earliest:
        return None
    for i in range(earliest, latest + 1):
        res = _evaluate_window(bars, vwaps, i, j, running_high, cfg)
        if res is not None:
            return res
    return None


def _build_breakout(base: dict, bar: dict, bar_idx: int, cfg: ScanSettings, live: bool = False) -> dict:
    vol = bar.get("v", 0.0)
    vol_mult = round(vol / base["avg_vol"], 2) if base["avg_vol"] > 0 else 0.0
    entry = round(base["range_high"] + cfg.breakout_tick_offset, 4)
    stop = round(base["range_low"] - cfg.breakout_tick_offset, 4)
    risk_per_share = round(max(0.01, entry - stop), 4)
    risk_pct = round((risk_per_share / entry * 100.0) if entry > 0 else 0.0, 2)
    grade = "A+" if vol_mult >= 4.0 else ("A" if vol_mult >= 3.0 else "B")
    return {
        "t": bar["t"],
        "bar_idx": bar_idx,
        "price": round(bar["c"], 4),
        "high": round(bar["h"], 4),
        "vol": int(vol),
        "base_avg_vol": round(base["avg_vol"], 1),
        "vol_mult": vol_mult,
        "entry": entry,
        "stop": stop,
        "risk_per_share": risk_per_share,
        "risk_pct": risk_pct,
        "target_2r": round(entry + 2.0 * risk_per_share, 4),
        "target_3r": round(entry + 3.0 * risk_per_share, 4),
        "grade": grade,
        "live": live,
        "base": base,
    }


def _find_halt_trail(
    breakouts: list[dict],
    halts: list[dict],
    cfg: ScanSettings,
) -> Optional[dict]:
    if not breakouts or not halts:
        return None
    bo = breakouts[-1]
    latest_halt: Optional[dict] = None
    resumed = False
    for h in halts:
        if h["t"] < bo["t"]:
            continue
        if h.get("kind") == "HALT" and h.get("price", 0.0) > bo["entry"]:
            latest_halt = h
            resumed = False
        elif h.get("kind") == "RESUME" and latest_halt is not None and h["t"] >= latest_halt["t"]:
            resumed = True
    if latest_halt is None:
        return None
    halt_price = round(latest_halt["price"], 4)
    return {
        "halt_t": latest_halt["t"],
        "halt_price": halt_price,
        "trail_stop": round(halt_price - cfg.breakout_tick_offset, 4),
        "resumed": resumed,
    }


def detect_bases_and_breakouts(
    bars: list[dict],
    vwaps: list[float],
    session_high: float,
    halts: list[dict],
    cfg: ScanSettings,
    live_bar: Optional[dict] = None,
) -> dict:
    """Detect completed bases + breakouts, active base, and upside halt trail."""
    n = len(bars)
    breakouts: list[dict] = []
    active_base: Optional[dict] = None
    if n < cfg.base_min_bars:
        return {
            "active_base": None,
            "breakouts": [],
            "halt_trail": None,
            "state": "IDLE",
        }

    # Prefix highs so each historical step uses only information available at that bar.
    prefix_highs: list[float] = []
    rh = 0.0
    for b in bars:
        rh = max(rh, b["h"])
        prefix_highs.append(rh)

    last_bo_idx = -1
    cand_base: Optional[dict] = None

    for j in range(cfg.base_min_bars - 1, n):
        bar = bars[j]
        # First check whether bar `j` breaks out of a base ending on `j - 1`
        if cand_base is not None and cand_base["end_idx"] == j - 1:
            if (
                bar["c"] > cand_base["range_high"]
                and cand_base["avg_vol"] > 0
                and bar.get("v", 0.0) >= cfg.breakout_vol_mult * cand_base["avg_vol"]
            ):
                bo = _build_breakout(cand_base, bar, j, cfg, live=False)
                breakouts.append(bo)
                last_bo_idx = j
                cand_base = None
                continue

        # Otherwise see if bar `j` completes/extends a valid base
        found = _find_longest_base_ending_at(
            bars, vwaps, j, last_bo_idx + 1, prefix_highs[j], cfg
        )
        if found is not None:
            cand_base = found
        elif cand_base is not None and cand_base["end_idx"] < j - 2:
            # Allow a brief 1-2 bar pause without wiping out a base immediately
            cand_base = None

    # Active base: prefer a valid base ending at the latest closed bar,
    # also honoring a candle that formed up to 2 bars ago.
    if cand_base is not None and cand_base["end_idx"] >= n - 2:
        active_base = dict(cand_base)
        # Recompute dist_hod_pct against the overall session high if provided
        if session_high > 0:
            active_base["dist_hod_pct"] = round(
                max(0.0, (session_high - active_base["range_high"]) / session_high * 100.0), 2
            )

    # Check if the currently forming live bar is breaking out of the active base right now
    if (
        live_bar is not None
        and active_base is not None
        and live_bar["c"] > active_base["range_high"]
        and active_base["avg_vol"] > 0
        and live_bar.get("v", 0.0) >= cfg.breakout_vol_mult * active_base["avg_vol"]
    ):
        bo = _build_breakout(active_base, live_bar, n, cfg, live=True)
        breakouts.append(bo)
        active_base = None

    halt_trail = _find_halt_trail(breakouts, halts, cfg)
    if halt_trail is not None:
        state = "HALT_TRAIL"
    elif breakouts:
        state = "BREAKOUT"
    elif active_base is not None:
        state = "BASING"
    else:
        state = "IDLE"

    return {
        "active_base": active_base,
        "breakouts": breakouts,
        "halt_trail": halt_trail,
        "state": state,
    }
