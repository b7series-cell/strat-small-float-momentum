"""Unit tests proving backtester is lookahead-free and models halt trails & slippage accurately."""
from datetime import datetime
from zoneinfo import ZoneInfo

from app.config import ScanSettings
from app.indicator import compute_vwap_series, detect_bases_and_breakouts
from tools.backtest import detect_luld_halts_from_bars, simulate_symbol_day

ET = ZoneInfo("America/New_York")


def _ms(h, m):
    return int(datetime(2026, 12, 1, h, m, tzinfo=ET).timestamp() * 1000)


def _bar(idx, o, h, l, c, v, start_h=9, start_m=30, extra_min=0):
    t = _ms(start_h, start_m) + (idx + extra_min) * 60_000
    return {"t": t, "o": o, "h": h, "l": l, "c": c, "v": v}


def _make_setup_bars():
    bars = []
    # Impulse (bars 0..4)
    for i in range(5):
        bars.append(_bar(i, 2.8 + i * 0.5, 3.4 + i * 0.5, 2.8 + i * 0.5, 3.35 + i * 0.5, 350_000))
    # Tight declining-vol base (bars 5..16)
    for k in range(12):
        c = 5.65 + (0.06 if k % 2 == 0 else -0.04)
        bars.append(_bar(
            5 + k, c - 0.02, 5.93 if k == 2 else c + 0.07,
            5.39 if k == 4 else c - 0.07, c, 170_000 - k * 9_000,
        ))
    # Breakout bar (idx 17)
    bars.append(_bar(17, 5.75, 6.20, 5.72, 6.10, 580_000))
    return bars


def test_detect_bases_matches_bar_by_bar_prefix_replay():
    cfg = ScanSettings()
    bars = _make_setup_bars()
    bars.append(_bar(18, 6.10, 6.80, 6.08, 6.75, 420_000))
    full_vwaps = compute_vwap_series(bars)
    full_bo = detect_bases_and_breakouts(bars, full_vwaps, 0.0, [], cfg)["breakouts"]

    # Replay bar-by-bar using strictly truncated prefix
    prefix_bo = []
    for k in range(cfg.base_min_bars, len(bars) + 1):
        sub = bars[:k]
        res = detect_bases_and_breakouts(sub, compute_vwap_series(sub), 0.0, [], cfg)
        if res["breakouts"] and res["breakouts"][-1]["bar_idx"] == k - 1:
            prefix_bo.append(res["breakouts"][-1])

    assert len(full_bo) == len(prefix_bo) == 1
    assert full_bo[0]["bar_idx"] == prefix_bo[0]["bar_idx"]
    assert full_bo[0]["entry"] == prefix_bo[0]["entry"]
    assert full_bo[0]["stop"] == prefix_bo[0]["stop"]


def test_detect_luld_halts_from_bars():
    bars = [
        _bar(0, 6.00, 6.10, 5.95, 6.05, 100_000),
        _bar(1, 6.05, 6.50, 6.04, 6.45, 200_000),
        _bar(2, 6.45, 7.10, 6.44, 7.09, 300_000),
        # 5-minute halt gap before reopen bar
        _bar(3, 7.60, 7.80, 7.40, 7.65, 250_000, extra_min=5),
        # Normal 1-min gap afterwards
        _bar(4, 7.65, 7.75, 7.55, 7.70, 120_000, extra_min=5),
    ]
    halts = detect_luld_halts_from_bars(bars)
    assert 2 in halts
    assert halts[2]["halt_price"] == 7.09
    assert halts[2]["trail_stop"] == 7.08
    assert halts[2]["reopen_idx"] == 3
    assert 3 not in halts


def test_halt_trail_ratchets_and_slippage_orders_correctly():
    cfg = ScanSettings()
    bars = _make_setup_bars()
    # Push up to halt at 7.09 (idx 18), gap higher to 7.60 (idx 19), then pull back under 7.08 (idx 20)
    bars.append(_bar(18, 6.10, 7.10, 6.05, 7.09, 450_000))
    bars.append(_bar(19, 7.60, 7.90, 7.45, 7.70, 350_000, extra_min=5))
    bars.append(_bar(20, 7.40, 7.45, 7.00, 7.05, 200_000, extra_min=5))

    t0 = simulate_symbol_day("JEM", "2026-12-01", bars, 1.85, 300_000, cfg, risk_budget=50.0, slip_pct=0.0, halt_slip_pct=0.0)
    t5 = simulate_symbol_day("JEM", "2026-12-01", bars, 1.85, 300_000, cfg, risk_budget=50.0, slip_pct=0.005, halt_slip_pct=0.015)
    t15 = simulate_symbol_day("JEM", "2026-12-01", bars, 1.85, 300_000, cfg, risk_budget=50.0, slip_pct=0.015, halt_slip_pct=0.035)

    assert len(t0) == 1
    assert t0[0]["exit_reason"] == "HALT_TRAIL"
    assert t0[0]["final_stop"] == 7.08
    assert t0[0]["halted_count"] == 1
    assert t0[0]["pnl"] > t5[0]["pnl"] > t15[0]["pnl"]


def test_halt_reopen_gap_down_fills_at_reopen_minus_halt_slippage():
    cfg = ScanSettings()
    bars = _make_setup_bars()
    bars.append(_bar(18, 6.10, 7.10, 6.05, 7.09, 450_000))
    # Reopens BELOW 7.08 trail stop (gap down at 6.60)
    bars.append(_bar(19, 6.60, 6.75, 6.40, 6.50, 300_000, extra_min=5))

    trades = simulate_symbol_day("JEM", "2026-12-01", bars, 1.85, 300_000, cfg, risk_budget=50.0, slip_pct=0.0, halt_slip_pct=0.02)
    assert len(trades) == 1
    assert trades[0]["exit_reason"] == "HALT_TRAIL"
    assert trades[0]["exit"] == round(6.60 * 0.98, 4)
