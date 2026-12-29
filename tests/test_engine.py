"""Engine tests. Run from project folder:  .venv\\Scripts\\python -m pytest -v"""
from datetime import datetime
from zoneinfo import ZoneInfo

from app.config import ScanSettings
from app.engine import Engine

ET = ZoneInfo("America/New_York")


def ms(h, m, s=0):
    return int(datetime(2026, 11, 20, h, m, s, tzinfo=ET).timestamp() * 1000)


def agg(sym, t, price, vol, av, high=None, low=None, op=None):
    m = {"ev": "A", "sym": sym, "v": vol, "av": av, "o": price, "c": price,
         "h": high or price, "l": low or price, "s": t, "e": t + 1000}
    if op:
        m["op"] = op
    return m


def make(**daily):
    alerts = []
    e = Engine(ScanSettings(), on_alert=alerts.append)
    e.load_types({"AAA": "CS", "ETF": "ETF", "BIG": "CS", "JEM": "CS"})
    e.load_floats({"AAA": 5_000_000, "BIG": 2_000_000_000, "JEM": 3_200_000})
    e.load_daily({
        "AAA": {"avg_vol": 500_000, "prev_close": 4.0, "prev_high": 4.2},
        "ETF": {"avg_vol": 500_000, "prev_close": 4.0, "prev_high": 4.2},
        "BIG": {"avg_vol": 20_000_000, "prev_close": 100.0, "prev_high": 101.0},
        "JEM": {"avg_vol": 400_000, "prev_close": 1.85, "prev_high": 2.0},
        **daily,
    })
    return e, alerts


def test_hod_fires_on_new_high_and_merges_bursts():
    e, alerts = make()
    e.on_agg(agg("AAA", ms(8, 0, 0), 5.00, 60_000, 60_000))
    assert not alerts
    e.on_agg(agg("AAA", ms(8, 0, 1), 5.10, 20_000, 80_000))
    assert [a["scan"] for a in alerts] == ["hod"]
    a = alerts[0]
    assert a["sym"] == "AAA" and a["gap"] == 27.5 and a["float"] == 5_000_000
    e.on_agg(agg("AAA", ms(8, 0, 2), 5.20, 20_000, 100_000))
    assert len(e.alerts["hod"]) == 1 and e.alerts["hod"][0]["count"] == 2
    e.on_agg(agg("AAA", ms(8, 0, 30), 5.30, 20_000, 120_000))
    assert len(e.alerts["hod"]) == 2


def test_hod_no_alert_without_new_high_or_for_etf():
    e, alerts = make()
    e.on_agg(agg("AAA", ms(8, 0, 0), 5.00, 60_000, 60_000))
    e.on_agg(agg("AAA", ms(8, 0, 1), 4.95, 60_000, 120_000))
    e.on_agg(agg("ETF", ms(8, 0, 0), 5.00, 60_000, 60_000))
    e.on_agg(agg("ETF", ms(8, 0, 1), 5.10, 60_000, 120_000))
    assert not alerts


def test_hod_suppressed_until_backfill_then_uses_true_high():
    e, alerts = make()
    e.trading_date = "2026-11-20"
    pend = e.load_snapshot([{"ticker": "AAA", "prevDay": {"c": 4.0, "h": 4.2},
                             "min": {"av": 300_000, "c": 5.0}}], needs_backfill=True)
    assert pend == ["AAA"]
    e.on_agg(agg("AAA", ms(8, 0, 0), 5.00, 20_000, 320_000))
    e.on_agg(agg("AAA", ms(8, 0, 1), 5.10, 20_000, 340_000))
    assert not alerts and "AAA" in e.want_backfill
    e.apply_backfill("AAA", [{"t": ms(7, 0), "o": 5, "h": 6.0, "l": 5, "c": 5.0, "v": 300_000}])
    e.on_agg(agg("AAA", ms(8, 0, 2), 5.50, 20_000, 360_000))
    assert not alerts
    e.on_agg(agg("AAA", ms(8, 0, 3), 6.05, 20_000, 380_000))
    assert len(alerts) == 1


def premarket(e, sym, price, pm_high, vol):
    e.on_agg(agg(sym, ms(9, 0), price, vol, vol, high=pm_high))


def test_pmh_break_fires_once_on_close_over_both_levels():
    e, alerts = make()
    premarket(e, "BIG", 100.5, 101.5, 1_000_000)
    e.on_agg(agg("BIG", ms(9, 30, 5), 101.2, 400_000, 1_400_000, op=101.2))
    e.on_agg(agg("BIG", ms(9, 30, 50), 101.9, 400_000, 1_800_000, op=101.2))
    e.tick(ms(9, 31, 1))
    pmh = [a for a in alerts if a["scan"] == "pmh"]
    assert len(pmh) == 1 and pmh[0]["pmh"] == 101.5 and pmh[0]["pdh"] == 101.0
    e.on_agg(agg("BIG", ms(9, 31, 5), 102.5, 400_000, 2_200_000, op=101.2))
    e.tick(ms(9, 32, 1))
    assert len([a for a in alerts if a["scan"] == "pmh"]) == 1


def test_pmh_needs_close_above_prior_day_high_too():
    e, alerts = make(BIG={"avg_vol": 20_000_000, "prev_close": 100.0, "prev_high": 103.0})
    premarket(e, "BIG", 100.5, 101.5, 1_000_000)
    e.on_agg(agg("BIG", ms(9, 30, 5), 101.9, 800_000, 1_800_000, op=101.2))
    e.tick(ms(9, 31, 1))
    assert not [a for a in alerts if a["scan"] == "pmh"]


def test_pmh_outside_window_and_low_volume_ignored():
    e, alerts = make()
    premarket(e, "BIG", 100.5, 101.5, 1_000_000)
    e.on_agg(agg("BIG", ms(9, 46, 5), 102.0, 800_000, 1_800_000, low=101.0, op=101.2))
    e.tick(ms(9, 47, 1))
    assert not [a for a in alerts if a["scan"] == "pmh"]
    e2, alerts2 = make()
    premarket(e2, "BIG", 100.5, 101.5, 10_000)
    e2.on_agg(agg("BIG", ms(9, 30, 5), 102.0, 1_000, 11_000, low=101.0, op=101.2))
    e2.tick(ms(9, 31, 1))
    assert not [a for a in alerts2 if a["scan"] == "pmh"]


def test_gappers_ranked_and_filtered():
    e, _ = make()
    e.on_agg(agg("AAA", ms(8, 0), 5.0, 80_000, 80_000))
    e.on_agg(agg("BIG", ms(8, 0), 106.0, 80_000, 80_000))
    e.on_agg(agg("ETF", ms(8, 0), 6.0, 80_000, 80_000))
    g = e.gappers()
    assert [r["sym"] for r in g] == ["AAA", "BIG"] and g[0]["gap"] == 25.0
    e.on_agg(agg("AAA", ms(9, 30, 1), 5.5, 10_000, 90_000, op=4.8))
    row = e.gappers()[0]
    assert row["gap"] == 20.0 and row["chg"] == 37.5


def test_halt_and_resume():
    e, alerts = make()
    e.on_agg(agg("AAA", ms(9, 40), 5.0, 80_000, 80_000))
    e.on_luld({"ev": "LULD", "T": "AAA", "h": 5.5, "l": 4.5, "i": [17], "t": ms(9, 41) * 10**6})
    e.on_luld({"ev": "LULD", "T": "AAA", "h": 5.5, "l": 4.5, "i": [17], "t": ms(9, 41, 5)})
    e.on_luld({"ev": "LULD", "T": "AAA", "h": 5.5, "l": 4.5, "i": [18], "t": ms(9, 46)})
    kinds = [a["kind"] for a in alerts if a["scan"] == "halts"]
    assert kinds == ["HALT", "RESUME"]
    assert alerts[-2]["t"] == ms(9, 41)


def test_new_day_resets_intraday_state():
    e, _ = make()
    e.on_agg(agg("AAA", ms(8, 0), 5.0, 80_000, 80_000))
    e.on_agg(agg("AAA", ms(8, 0) + 86_400_000, 4.1, 1_000, 1_000))
    s = e.syms["AAA"]
    assert s.cum_vol == 1_000 and s.session_high == 4.1


def test_hod_merge_is_capped_so_long_runs_start_new_rows():
    e, _ = make()
    av = 60_000
    e.on_agg(agg("AAA", ms(8, 0, 0), 5.00, 60_000, av))
    for i in range(1, 50):
        av += 5_000
        e.on_agg(agg("AAA", ms(8, 0, i), 5.00 + i * 0.01, 5_000, av))
    rows = e.alerts["hod"]
    assert len(rows) >= 2 and all(r["span"] <= 21 for r in rows)
    assert sum(r["count"] for r in rows) == 49


def test_video_scanners_pm_rvol_and_near_high_vwap():
    e, _ = make()
    # JEM premarket burst to 5.80 (prev 1.85 => +213%), pm_vol 2.2M, avg_vol 400K => 5.5x day RVOL
    e.on_agg(agg("JEM", ms(9, 10), 4.20, 1_200_000, 1_200_000, high=4.40, low=3.90))
    e.on_agg(agg("JEM", ms(9, 25), 5.80, 1_000_000, 2_200_000, high=5.90, low=5.50))
    # ETF should be excluded from all three video scanners
    e.on_agg(agg("ETF", ms(9, 25), 5.80, 3_000_000, 3_000_000, high=5.90, low=5.50))

    s1 = e.pm_movers()
    assert [r["sym"] for r in s1] == ["JEM"]
    s2 = e.rvol_movers()
    assert [r["sym"] for r in s2] == ["JEM"]
    s3 = e.near_high_vwap()
    assert [r["sym"] for r in s3] == ["JEM"]


def test_active_setups_breakout_alert_and_chart_payload():
    e, alerts = make()
    e.trading_date = "2026-11-20"
    # Backfill impulse + 12-min tight declining-volume base above VWAP for JEM
    bars = []
    t0 = ms(9, 20)
    for i in range(5):
        bars.append({"t": t0 + i * 60_000, "o": 2.8 + i * 0.5, "h": 3.4 + i * 0.5,
                     "l": 2.8 + i * 0.5, "c": 3.35 + i * 0.5, "v": 300_000})
    for k in range(12):
        c = 5.65 + (0.06 if k % 2 == 0 else -0.04)
        bars.append({"t": t0 + (5 + k) * 60_000, "o": c - 0.02,
                     "h": 5.93 if k == 2 else c + 0.07,
                     "l": 5.39 if k == 4 else c - 0.07,
                     "c": c, "v": 160_000 - k * 9_000})
    e.apply_backfill("JEM", bars)
    e.now_ms = t0 + 17 * 60_000

    setups = e.active_setups()
    assert len(setups) == 1 and setups[0]["sym"] == "JEM" and setups[0]["state"] == "BASING"

    payload = e.chart_payload("JEM", tf=1, risk_budget=50.0)
    assert payload["found"] is True
    assert payload["active_base"]["range_high"] == 5.93
    assert payload["active_base"]["range_low"] == 5.39
    assert payload["risk_calc"]["entry"] == 5.94
    assert payload["risk_calc"]["stop"] == 5.38
    assert payload["risk_calc"]["shares"] == 89

    # Now push a live breakout aggregate (volume >= 2.5x base avg ~110K)
    av = sum(b["v"] for b in bars) + 520_000
    e.on_agg(agg("JEM", t0 + 17 * 60_000 + 5000, 6.25, 520_000, av, high=6.30, low=5.70))
    bos = [a for a in alerts if a["scan"] == "breakouts"]
    assert len(bos) == 1 and bos[0]["sym"] == "JEM" and bos[0]["grade"] == "A+"

    # Upside halt updates halt_trail WITHOUT corrupting initial position sizing
    e.on_agg(agg("JEM", t0 + 18 * 60_000 + 5000, 7.09, 120_000, av + 120_000, high=7.10, low=6.90))
    e.on_luld({"ev": "LULD", "T": "JEM", "h": 7.10, "l": 5.80, "i": [17], "t": t0 + 18 * 60_000 + 6000})
    after_halt = e.chart_payload("JEM", tf=1, risk_budget=50.0)
    assert after_halt["state"] == "HALT_TRAIL"
    assert after_halt["halt_trail"]["trail_stop"] == 7.08
    assert after_halt["risk_calc"]["stop"] == 5.38
    assert after_halt["risk_calc"]["shares"] == 89
    assert after_halt["risk_calc"]["trail_stop"] == 7.08
