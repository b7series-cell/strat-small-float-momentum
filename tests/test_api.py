"""FastAPI route tests using TestClient (no external network)."""
from datetime import datetime
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient

from app import main as app_main

ET = ZoneInfo("America/New_York")


def _ms(h, m):
    return int(datetime(2026, 12, 1, h, m, tzinfo=ET).timestamp() * 1000)


def test_healthz_state_and_chart_routes(monkeypatch):
    # Prevent real Massive bootstrap during unit tests
    async def noop():
        return None

    monkeypatch.setattr(app_main.scanner, "start", noop)
    monkeypatch.setattr(app_main.scanner, "stop", noop)
    monkeypatch.setattr(app_main.settings, "app_password", "")

    eng = app_main.scanner.engine
    eng.trading_date = "2026-12-01"
    eng.load_types({"JEM": "CS"})
    eng.load_floats({"JEM": 3_200_000})
    eng.load_daily({"JEM": {"avg_vol": 400_000, "prev_close": 1.85, "prev_high": 2.0}})
    t0 = _ms(9, 20)
    bars = [
        {"t": t0 + i * 60_000, "o": 2.8 + i * 0.5, "h": 3.4 + i * 0.5,
         "l": 2.8 + i * 0.5, "c": 3.35 + i * 0.5, "v": 280_000}
        for i in range(5)
    ] + [
        {"t": t0 + (5 + k) * 60_000, "o": 5.65, "h": 5.93 if k == 2 else 5.75,
         "l": 5.39 if k == 4 else 5.55, "c": 5.68, "v": 150_000 - k * 8_000}
        for k in range(12)
    ]
    eng.apply_backfill("JEM", bars)
    eng.now_ms = t0 + 17 * 60_000

    with TestClient(app_main.app) as client:
        r = client.get("/healthz")
        assert r.status_code == 200 and r.json() == {"ok": True}

        r = client.get("/")
        assert r.status_code == 200 and "Small Float Momentum" in r.text

        r = client.get("/static/lightweight-charts.js")
        assert r.status_code == 200 and "LightweightCharts" in r.text

        r = client.get("/api/state")
        assert r.status_code == 200
        body = r.json()
        assert "tables" in body and "alerts" in body
        assert "setups" in body["tables"] and "pm_movers" in body["tables"]
        assert "rvol_movers" in body["tables"] and "near_high_vwap" in body["tables"]
        assert "breakouts" in body["alerts"]

        r = client.get("/api/chart/JEM?tf=2&risk=100")
        assert r.status_code == 200
        ch = r.json()
        assert ch["found"] is True and ch["tf"] == 2
        assert len(ch["bars"]) > 0 and len(ch["vwaps"]) == len(ch["bars"])
        assert ch["risk_calc"]["risk_budget"] == 100.0
        assert ch["risk_calc"]["shares"] > 0


def test_auth_gate_blocks_when_password_set(monkeypatch):
    async def noop():
        return None

    monkeypatch.setattr(app_main.scanner, "start", noop)
    monkeypatch.setattr(app_main.scanner, "stop", noop)
    monkeypatch.setattr(app_main.settings, "app_password", "secret123")

    with TestClient(app_main.app) as client:
        assert client.get("/healthz").status_code == 200
        assert client.get("/api/state").status_code == 401
        r = client.get("/", follow_redirects=False)
        assert r.status_code == 303 and r.headers["location"] == "/login"
