"""Offline unit tests for Webull OpenAPI market data adapter, halts feed, and Scanner integration."""
import json
from datetime import date, datetime, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from app import halts
from app.config import Settings
from app.main import Scanner
from app.webull_feed import PartialResult, WebullError, WebullRest, quote_from_snapshot

ET = ZoneInfo("America/New_York")


def _ms(y, mo, d, h, mi):
    return int(datetime(y, mo, d, h, mi, tzinfo=ET).timestamp() * 1000)


class _Resp:
    def __init__(self, status_code, payload):
        self.status_code = status_code
        self._payload = payload
        self.text = json.dumps(payload)

    def json(self):
        return self._payload


def test_quote_from_snapshot_regular_extended_and_stale():
    sess = date(2026, 12, 28)
    # Regular + extended hours today (extended is newer)
    q = quote_from_snapshot(
        {
            "symbol": "JEM",
            "price": "5.50",
            "pre_close": "2.00",
            "open": "3.00",
            "high": "5.80",
            "volume": "1000000",
            "out_standing_shares": "3200000",
            "last_trade_time": _ms(2026, 12, 28, 15, 59),
            "extend_hour_last_price": "6.10",
            "extend_hour_high": "6.25",
            "extend_hour_volume": "250000",
            "extend_hour_last_trade_time": _ms(2026, 12, 28, 16, 15),
        },
        sess,
    )
    assert q is not None
    assert q.price == 6.10
    assert q.prev_close == 2.00
    assert q.open == 3.00
    assert q.high == 6.25
    assert q.volume == 1_250_000
    assert q.float_shares == 3_200_000

    # Stale prior-day fields dropped; close becomes prev_close
    q_stale = quote_from_snapshot(
        {
            "symbol": "OLD",
            "price": "4.50",
            "close": "4.40",
            "high": "4.90",
            "volume": "999999",
            "last_trade_time": _ms(2026, 12, 24, 15, 59),
        },
        sess,
    )
    assert q_stale is not None
    assert q_stale.price == 4.40
    assert q_stale.prev_close == 4.40
    assert q_stale.volume == 0.0
    assert q_stale.open == 0.0


def test_webull_quotes_splits_417_and_isolates_bad_symbol(tmp_path):
    class FakeApi:
        def get_snapshot(self, syms_csv, cat, extend_hour_required=True):
            syms = syms_csv.split(",")
            if "BAD" in syms:
                return _Resp(417, {"error": "unsupported symbol"})
            if "ETF1" in syms and cat == "US_STOCK":
                return _Resp(417, {"error": "wrong category"})
            return _Resp(
                200,
                [
                    {
                        "symbol": s,
                        "price": "5.00",
                        "pre_close": "4.00",
                        "volume": "100000",
                        "last_trade_time": _ms(2026, 12, 28, 10, 0),
                    }
                    for s in syms
                ],
            )

    s = Settings(data_provider="webull", webull_app_key="k", webull_app_secret="sec")
    rest = WebullRest(s, api=FakeApi(), screener=SimpleNamespace(), cache_dir=tmp_path)
    out = rest.quotes(["AAA", "BAD", "ETF1"], date(2026, 12, 28))
    assert set(out.keys()) == {"AAA", "ETF1"}
    assert "BAD" in rest.rejected
    assert rest.kinds["ETF1"] == "ETF"


def test_webull_quotes_partial_result_keeps_good_batches(tmp_path):
    calls = {"n": 0}

    class FakeApi:
        def get_snapshot(self, syms_csv, cat, extend_hour_required=True):
            calls["n"] += 1
            if calls["n"] == 1:
                return _Resp(
                    200,
                    [{
                        "symbol": "AAA",
                        "price": "5.00",
                        "pre_close": "4.00",
                        "volume": "100000",
                        "last_trade_time": _ms(2026, 12, 28, 10, 0),
                    }],
                )
            return _Resp(403, {"error": "forbidden"})

    s = Settings(data_provider="webull", webull_app_key="k", webull_app_secret="sec")
    rest = WebullRest(s, api=FakeApi(), screener=SimpleNamespace(), cache_dir=tmp_path)
    syms = ["AAA"] + [f"S{i:03d}" for i in range(105)]
    with pytest.raises(PartialResult) as exc:
        rest.quotes(syms, date(2026, 12, 28))
    assert "AAA" in exc.value.got


def test_webull_daily_stats_and_minute_bars_filtering_and_cache(tmp_path):
    class FakeApi:
        def get_batch_history_bar(self, chunk, cat, timespan, count=20, trading_sessions=None):
            if timespan == "D":
                return _Resp(
                    200,
                    [{
                        "symbol": "JEM",
                        "result": [
                            {"time": _ms(2026, 12, 24, 16, 0), "close": "1.80", "high": "1.90", "volume": "300000"},
                            {"time": _ms(2026, 12, 25, 16, 0), "close": "1.85", "high": "2.00", "volume": "500000"},
                            # today's partial bar must be excluded from completed prior stats
                            {"time": _ms(2026, 12, 28, 11, 0), "close": "6.00", "high": "7.00", "volume": "9999999"},
                        ],
                    }],
                )
            assert timespan == "M1" and trading_sessions == "PRE,RTH,ATH"
            return _Resp(
                200,
                [{
                    "symbol": "JEM",
                    "result": [
                        # prior day -> dropped
                        {"time": _ms(2026, 12, 25, 15, 59), "open": "1.8", "high": "1.9", "low": "1.8", "close": "1.85", "volume": "1000"},
                        # today -> kept
                        {"time": _ms(2026, 12, 28, 9, 30), "open": "5.4", "high": "5.6", "low": "5.3", "close": "5.5", "volume": "50000"},
                    ],
                }],
            )

    s = Settings(data_provider="webull", webull_app_key="k", webull_app_secret="sec")
    rest = WebullRest(s, api=FakeApi(), screener=SimpleNamespace(), cache_dir=tmp_path)
    daily = rest.daily_stats(["JEM"], "2026-12-28", sessions=20)
    assert daily["JEM"] == {"prev_close": 1.85, "prev_high": 2.0, "avg_vol": 400_000.0}
    assert (tmp_path / "webull_daily_2026-12-28.json").exists()

    m1 = rest.minute_bars(["JEM"], "2026-12-28", count=600)
    assert len(m1["JEM"]) == 1
    assert m1["JEM"][0]["c"] == 5.5 and m1["JEM"][0]["v"] == 50_000


def test_nasdaq_halts_xml_parsing():
    xml = """<?xml version="1.0" encoding="utf-8"?>
    <rss version="2.0" xmlns:ndaq="http://www.nasdaqtrader.com/">
      <channel>
        <item>
          <ndaq:HaltDate>12/28/2026</ndaq:HaltDate>
          <ndaq:HaltTime>10:15:02</ndaq:HaltTime>
          <ndaq:IssueSymbol>JEM</ndaq:IssueSymbol>
          <ndaq:IssueName>JEM Corp</ndaq:IssueName>
          <ndaq:Market>NASDAQ</ndaq:Market>
          <ndaq:ReasonCode>LUDP</ndaq:ReasonCode>
          <ndaq:ResumptionDate>12/28/2026</ndaq:ResumptionDate>
          <ndaq:ResumptionTradeTime>10:20:05</ndaq:ResumptionTradeTime>
        </item>
      </channel>
    </rss>"""
    items = halts.parse(xml)
    assert len(items) == 1
    assert items[0]["symbol"] == "JEM"
    assert items[0]["code"] == "LUDP"
    assert items[0]["reason"] == "Volatility pause"
    assert items[0]["halted_at"].hour == 10 and items[0]["halted_at"].minute == 15
    assert items[0]["resume_at"].minute == 20


def test_scanner_webull_quote_adapter_and_m1_breakout_alert():
    s = Settings(data_provider="webull", webull_app_key="k", webull_app_secret="sec")
    sc = Scanner(s)
    sc.engine.trading_date = "2026-12-28"
    sc.engine.load_types({"JEM": "CS"})
    sc.engine.load_daily({"JEM": {"avg_vol": 400_000, "prev_close": 1.85, "prev_high": 2.0}})

    # Initial snapshot sets baseline without firing HOD alert
    q0 = quote_from_snapshot(
        {
            "symbol": "JEM", "price": "5.70", "pre_close": "1.85",
            "high": "5.93", "volume": "2000000", "out_standing_shares": "3200000",
            "last_trade_time": _ms(2026, 12, 28, 10, 0),
        },
        date(2026, 12, 28),
    )
    sc.apply_webull_quote("JEM", q0, emit_alerts=False)
    assert not sc.engine.alerts["hod"]

    # Backfill impulse + tight declining-volume base
    t0 = _ms(2026, 12, 28, 9, 40)
    bars = [
        {"t": t0 + i * 60_000, "o": 2.8 + i * 0.5, "h": 3.4 + i * 0.5,
         "l": 2.8 + i * 0.5, "c": 3.35 + i * 0.5, "v": 280_000}
        for i in range(5)
    ] + [
        {"t": t0 + (5 + k) * 60_000, "o": 5.65, "h": 5.93 if k == 2 else 5.75,
         "l": 5.39 if k == 4 else 5.55, "c": 5.68, "v": 150_000 - k * 8_000}
        for k in range(12)
    ]
    sc.engine.apply_backfill("JEM", bars, emit_alerts=False)
    assert sc.engine.syms["JEM"].setup_state == "BASING"

    # Subsequent M1 refresh adds breakout bar -> emits breakout alert!
    bo_bar = {"t": t0 + 17 * 60_000, "o": 5.72, "h": 6.40, "l": 5.70, "c": 6.32, "v": 560_000}
    sc.engine.apply_backfill("JEM", bars + [bo_bar], emit_alerts=True)
    assert len(sc.engine.alerts["breakouts"]) == 1
    assert sc.engine.alerts["breakouts"][0]["sym"] == "JEM"


def test_webull_quote_does_not_paint_old_session_hod_onto_new_candles():
    s = Settings(data_provider="webull", webull_app_key="k", webull_app_secret="sec")
    sc = Scanner(s)
    sc.engine.trading_date = "2026-12-29"
    sc.engine.load_types({"SGLY": "CS"})
    sc.engine.load_daily({"SGLY": {"avg_vol": 500_000, "prev_close": 5.09, "prev_high": 5.30}})

    # Earlier baseline establishes session HOD of $6.65
    q0 = quote_from_snapshot(
        {
            "symbol": "SGLY", "price": "5.90", "pre_close": "5.09",
            "high": "6.65", "volume": "300000", "out_standing_shares": "600000",
            "last_trade_time": _ms(2026, 12, 29, 7, 25),
        },
        date(2026, 12, 29),
    )
    sc.apply_webull_quote("SGLY", q0, emit_alerts=False)
    assert sc.engine.syms["SGLY"].session_high == 6.65

    # Next minute prints at $5.80 with stale cumulative session HOD $6.65 -> candle high must be $5.80
    q1 = quote_from_snapshot(
        {
            "symbol": "SGLY", "price": "5.80", "pre_close": "5.09",
            "high": "6.65", "volume": "305000", "out_standing_shares": "600000",
            "last_trade_time": _ms(2026, 12, 29, 7, 30),
        },
        date(2026, 12, 29),
    )
    sc.apply_webull_quote("SGLY", q1, emit_alerts=True)
    sym = sc.engine.syms["SGLY"]
    assert sym.bar_h == 5.80
    assert sym.session_high == 6.65

    # Identical duplicate snapshot in a new minute (no new vol/price/high) must not open an empty bar
    q_dup = quote_from_snapshot(
        {
            "symbol": "SGLY", "price": "5.80", "pre_close": "5.09",
            "high": "6.65", "volume": "305000", "out_standing_shares": "600000",
            "last_trade_time": _ms(2026, 12, 29, 7, 31),
        },
        date(2026, 12, 29),
    )
    prev_bar_min = sym.bar_min
    sc.apply_webull_quote("SGLY", q_dup, emit_alerts=True)
    assert sym.bar_min == prev_bar_min

    # Genuine new session high ($6.75) updates both bar high and session_high
    q_nh = quote_from_snapshot(
        {
            "symbol": "SGLY", "price": "6.70", "pre_close": "5.09",
            "high": "6.75", "volume": "320000", "out_standing_shares": "600000",
            "last_trade_time": _ms(2026, 12, 29, 7, 32),
        },
        date(2026, 12, 29),
    )
    sc.apply_webull_quote("SGLY", q_nh, emit_alerts=True)
    assert sym.bar_h == 6.75
    assert sym.session_high == 6.75
