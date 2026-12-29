"""Unit tests for the pure Low-Float Momentum indicator module."""
from datetime import datetime
from zoneinfo import ZoneInfo

from app.config import ScanSettings
from app.indicator import (
    aggregate_bars,
    compute_vwap_series,
    detect_bases_and_breakouts,
    position_size,
)

ET = ZoneInfo("America/New_York")


def ms(h, m):
    return int(datetime(2026, 12, 1, h, m, tzinfo=ET).timestamp() * 1000)


def bar(idx, o, h, l, c, v, start_h=10, start_m=0):
    t = ms(start_h, start_m) + idx * 60_000
    return {"t": t, "o": o, "h": h, "l": l, "c": c, "v": v}


def make_base_bars(above_vwap=True, declining=True, wide=False):
    bars = []
    # Initial impulse (bars 0..4) keeps VWAP low when above_vwap=True
    for i in range(5):
        if above_vwap:
            bars.append(bar(i, 3.0 + i * 0.5, 3.5 + i * 0.5, 3.0 + i * 0.5, 3.45 + i * 0.5, 300_000))
        else:
            bars.append(bar(i, 8.0, 8.1, 7.5, 7.6, 500_000))
    # Consolidation base (bars 5..16 => 12 bars)
    lo = 5.00 if wide else 5.40
    hi = 6.20 if wide else 5.90
    mid = (lo + hi) / 2
    for k in range(12):
        idx = 5 + k
        v = int(160_000 - k * 10_000) if declining else int(80_000 + k * 8_000)
        c = mid + (0.08 if k % 2 == 0 else -0.05)
        h = hi if k == 2 else c + 0.08
        l = lo if k == 4 else c - 0.08
        bars.append(bar(idx, c - 0.02, h, l, c, v))
    return bars


def test_compute_vwap_series():
    bars = [
        bar(0, 10, 12, 8, 10, 100),   # tp=10, cum_pv=1000, vwap=10
        bar(1, 10, 14, 12, 13, 300),  # tp=13, cum_pv=1000+3900=4900, v=400, vwap=12.25
    ]
    vw = compute_vwap_series(bars)
    assert vw[0] == 10.0
    assert round(vw[1], 4) == 12.25


def test_aggregate_bars_2m_and_5m():
    bars = [bar(i, 10 + i, 12 + i, 9 + i, 11 + i, 100) for i in range(5)]
    b2 = aggregate_bars(bars, 2)
    assert len(b2) == 3
    assert b2[0]["o"] == 10 and b2[0]["c"] == 12 and b2[0]["v"] == 200
    assert b2[0]["h"] == 13 and b2[0]["l"] == 9
    b5 = aggregate_bars(bars, 5)
    assert len(b5) == 1
    assert b5[0]["o"] == 10 and b5[0]["c"] == 15 and b5[0]["v"] == 500


def test_position_size_matches_video_example():
    # SMB JEM example: entry 5.94, stop 5.38 => 0.56 risk/sh, $50 budget => 89 shares
    ps = position_size(5.94, 5.38, 50.0)
    assert ps["risk_per_share"] == 0.56
    assert ps["shares"] == 89
    assert ps["exact_shares"] == 89.3
    assert ps["target_2r"] == 7.06
    assert ps["target_3r"] == 7.62


def test_detects_active_base_above_vwap_with_declining_volume():
    cfg = ScanSettings()
    bars = make_base_bars(above_vwap=True, declining=True, wide=False)
    vwaps = compute_vwap_series(bars)
    hod = max(b["h"] for b in bars)
    res = detect_bases_and_breakouts(bars, vwaps, hod, [], cfg)
    assert res["state"] == "BASING"
    assert res["active_base"] is not None
    assert res["active_base"]["range_high"] == 5.90
    assert res["active_base"]["range_low"] == 5.40
    assert res["active_base"]["vol_decline_pct"] > 0


def test_rejects_base_below_vwap_or_too_wide_or_expanding_vol():
    cfg = ScanSettings()

    b_below = make_base_bars(above_vwap=False, declining=True, wide=False)
    r_below = detect_bases_and_breakouts(b_below, compute_vwap_series(b_below), 8.1, [], cfg)
    assert r_below["active_base"] is None

    b_wide = make_base_bars(above_vwap=True, declining=True, wide=True)
    r_wide = detect_bases_and_breakouts(b_wide, compute_vwap_series(b_wide), 6.2, [], cfg)
    assert r_wide["active_base"] is None

    b_exp = make_base_bars(above_vwap=True, declining=False, wide=False)
    # Also make impulse vol lower so pre-base rule doesn't override
    for i in range(5):
        b_exp[i]["v"] = 50_000
    r_exp = detect_bases_and_breakouts(b_exp, compute_vwap_series(b_exp), 5.9, [], cfg)
    assert r_exp["active_base"] is None


def test_detects_breakout_and_upside_halt_trail():
    cfg = ScanSettings()
    bars = make_base_bars(above_vwap=True, declining=True, wide=False)
    # Append breakout bar (idx 17) closing well over 5.90 on ~4.5x avg base vol
    bo_bar = bar(17, 5.75, 6.40, 5.72, 6.28, 520_000)
    bars.append(bo_bar)
    vwaps = compute_vwap_series(bars)
    halts = [{"t": bo_bar["t"] + 60_000, "kind": "HALT", "price": 7.09}]
    res = detect_bases_and_breakouts(bars, vwaps, 7.09, halts, cfg)
    assert res["state"] == "HALT_TRAIL"
    assert len(res["breakouts"]) == 1
    bo = res["breakouts"][0]
    assert bo["entry"] == 5.91
    assert bo["stop"] == 5.39
    assert bo["grade"] == "A+"
    assert res["halt_trail"]["halt_price"] == 7.09
    assert res["halt_trail"]["trail_stop"] == 7.08
