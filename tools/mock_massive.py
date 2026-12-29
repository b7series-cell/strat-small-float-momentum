"""Simulated Massive feed for demos and testing. NOT real market data.

Starts at 09:38 ET (inside the 9:30-9:45 PMH window) with rich 1-minute history
modeled after the SMB Capital Low-Float Momentum examples:
  - JEM:  prev $1.85, float 3.2M, tight base $5.39-$5.93 above VWAP -> breaks out
          ~25s into demo on 5x vol, then halts up (LULD 17) at $7.09 (~55s) and resumes higher.
  - XHG:  prev $3.40, float 6.8M, base near $4.83 HOD -> breaks out ~75s on 8x vol.
  - AKAN: prev $0.78, float 8.5M, huge RVOL (>50x), base $0.97-$1.08 -> breaks out ~110s.
  - RUNR: HOD runner.
  - BIGC: large-cap crossing PMH+PDH inside 9:30-9:45 window for PMH Break.
  - ETFX: ETF that must be filtered out.

Run:  python tools/mock_massive.py      (listens on 127.0.0.1:8601)
"""
from __future__ import annotations

import asyncio
import json
import random
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

ET = ZoneInfo("America/New_York")
random.seed(42)
app = FastAPI()

START_WALL = time.time()
_today = datetime.now(ET).replace(hour=9, minute=38, second=0, microsecond=0)
SIM_START = _today.timestamp()
PM_OPEN_TS = datetime.now(ET).replace(hour=4, minute=0, second=0, microsecond=0).timestamp()


def sim_now() -> float:
    return SIM_START + (time.time() - START_WALL)


def et_min(ts: float) -> int:
    d = datetime.fromtimestamp(ts, ET)
    return d.hour * 60 + d.minute


def make_bar(t_sec: float, o: float, h: float, l: float, c: float, v: int) -> dict:
    return {
        "t": int(t_sec) * 1000,
        "o": round(o, 4),
        "h": round(max(o, h, c), 4),
        "l": round(min(o, l, c), 4),
        "c": round(c, 4),
        "v": int(v),
    }


class Tk:
    def __init__(self, name, typ, prev, avg_vol, flt, drift=0.0, vol_mult=1.0, gap=0.0, custom_bars=None):
        self.name, self.type, self.prev, self.avg_vol, self.float = name, typ, prev, avg_vol, flt
        self.prev_high = round(prev * 1.02, 4)
        self.drift, self.vol_mult = drift, vol_mult
        self.bars: list[dict] = []
        self.av = 0
        self.price = prev * (1 + gap)
        self.open = self.price
        self.halt_until = 0.0

        if custom_bars is not None:
            self.bars = custom_bars
            self.av = sum(b["v"] for b in self.bars)
            self.price = self.bars[-1]["c"]
            self.open = self.bars[-9]["o"] if len(self.bars) >= 9 else self.price
        else:
            p = self.price * (0.97 if gap else 1.0)
            t = PM_OPEN_TS
            while t < SIM_START:
                if random.random() < (0.65 if gap else 0.08):
                    o = p
                    p = max(0.2, p * (1 + random.gauss(0.00025 if gap else 0, 0.0028)))
                    v = int(self.avg_vol * self.vol_mult * random.uniform(0.00004, 0.00045))
                    self.bars.append(make_bar(t, o, max(o, p) * 1.001, min(o, p) * 0.999, p, v))
                    self.av += v
                t += 60
            if self.bars:
                self.price = self.bars[-1]["c"]


def build_base_history(
    impulse_low: float,
    impulse_high: float,
    base_low: float,
    base_high: float,
    base_bars: int = 22,
    v_impulse: int = 260_000,
    v_base_start: int = 160_000,
    v_base_end: int = 55_000,
) -> list[dict]:
    """Generate clean 08:30-09:38 ET 1-min bars ending in a tight declining-volume base above VWAP."""
    bars: list[dict] = []
    # 08:30 -> 09:38 is 68 minutes
    t0 = SIM_START - 68 * 60
    impulse_n = 68 - base_bars
    p = impulse_low
    for i in range(impulse_n):
        frac = (i + 1) / impulse_n
        target = impulse_low + (impulse_high - impulse_low) * (frac ** 1.35)
        o = p
        c = target + random.uniform(-0.02, 0.02) * (impulse_high - impulse_low)
        c = max(impulse_low * 0.98, min(impulse_high, c))
        # Early impulse keeps volume heavy so VWAP stays comfortably below the base
        v = int(v_impulse * (0.55 + 0.9 * (1 - abs(frac - 0.35))))
        h = max(o, c) + abs(c - o) * 0.15
        l = min(o, c) - abs(c - o) * 0.12
        bars.append(make_bar(t0 + i * 60, o, h, l, c, v))
        p = c

    # Ensure pre-market high is at least base_high so base sits near HOD
    mid = (base_low + base_high) / 2
    spread = base_high - base_low
    for k in range(base_bars):
        frac = k / max(1, base_bars - 1)
        o = p
        c = mid + spread * 0.22 * (1 if k % 3 == 0 else -0.6 if k % 3 == 1 else 0.15)
        c = max(base_low + spread * 0.18, min(base_high - spread * 0.15, c))
        h = min(base_high, max(o, c) + spread * 0.12)
        l = max(base_low, min(o, c) - spread * 0.12)
        if k == 1:
            h = base_high
        if k == 3:
            l = base_low
        # Tightening near the end of the base
        if k >= base_bars - 3:
            c = mid + spread * 0.25
            h = min(base_high - 0.01, c + spread * 0.08)
            l = max(base_low + spread * 0.2, c - spread * 0.08)
        v = int(v_base_start + (v_base_end - v_base_start) * frac)
        bars.append(make_bar(t0 + (impulse_n + k) * 60, o, h, l, c, max(1000, v)))
        p = c
    return bars


UNIVERSE: list[Tk] = [
    Tk(
        "JEM", "CS", 1.85, 400_000, 3_200_000,
        drift=0.0001, vol_mult=20, gap=2.15,
        custom_bars=build_base_history(
            impulse_low=2.40, impulse_high=5.93, base_low=5.39, base_high=5.93,
            base_bars=22, v_impulse=220_000, v_base_start=150_000, v_base_end=55_000,
        ),
    ),
    Tk(
        "XHG", "CS", 3.40, 500_000, 6_800_000,
        drift=0.0001, vol_mult=18, gap=0.40,
        custom_bars=build_base_history(
            impulse_low=3.45, impulse_high=4.83, base_low=4.48, base_high=4.83,
            base_bars=20, v_impulse=190_000, v_base_start=120_000, v_base_end=45_000,
        ),
    ),
    Tk(
        "AKAN", "CS", 0.78, 380_000, 8_500_000,
        drift=0.0001, vol_mult=30, gap=0.35,
        custom_bars=build_base_history(
            impulse_low=0.80, impulse_high=1.08, base_low=0.97, base_high=1.08,
            base_bars=24, v_impulse=900_000, v_base_start=260_000, v_base_end=70_000,
        ),
    ),
    Tk("RUNR", "CS", 4.80, 600_000, 4_100_000, drift=0.0010, vol_mult=38, gap=0.34),
    Tk("ZAPP", "CS", 2.10, 900_000, 9_500_000, drift=0.0006, vol_mult=24, gap=0.22),
    Tk("BIGC", "CS", 182.0, 40_000_000, 2_900_000_000, drift=0.00025, vol_mult=6, gap=0.015),
    Tk("ETFX", "ETF", 30.0, 2_000_000, None, drift=0.001, vol_mult=30, gap=0.28),
]

for i in range(150):
    UNIVERSE.append(
        Tk(
            f"T{i:03d}", "CS",
            round(random.uniform(1.5, 180), 2),
            random.choice([250_000, 800_000, 3_000_000, 10_000_000]),
            random.choice([6e6, 25e6, 120e6, 800e6]),
        )
    )
BY = {t.name: t for t in UNIVERSE}
EVENTS_FIRED: set[str] = set()


# ------------------------------------------------------------------ REST
@app.get("/demo/clock")
def clock():
    return {"now_ms": int(sim_now() * 1000)}


@app.get("/v3/reference/tickers")
def tickers():
    return {"results": [{"ticker": t.name, "type": t.type} for t in UNIVERSE]}


@app.get("/stocks/vX/float")
def floats():
    return {
        "status": "OK",
        "results": [
            {"ticker": t.name, "free_float": int(t.float), "free_float_percent": 80.0, "effective_date": "2026-01-01"}
            for t in UNIVERSE if t.float
        ],
    }


@app.get("/v2/aggs/grouped/locale/us/market/stocks/{day}")
def grouped(day: str):
    if datetime.fromisoformat(day).weekday() >= 5:
        return {"resultsCount": 0}
    return {
        "results": [
            {"T": t.name, "v": t.avg_vol, "h": round(t.prev_high, 4), "c": t.prev}
            for t in UNIVERSE
        ]
    }


@app.get("/v2/snapshot/locale/us/markets/stocks/tickers")
def snapshot():
    return {
        "tickers": [
            {
                "ticker": t.name,
                "prevDay": {"c": t.prev, "h": round(t.prev_high, 4)},
                "min": {"av": t.av, "c": round(t.price, 4)},
                "day": {"v": t.av, "c": round(t.price, 4)},
                "lastTrade": {"p": round(t.price, 4)},
            }
            for t in UNIVERSE if t.av
        ]
    }


@app.get("/v2/aggs/ticker/{ticker}/range/1/minute/{a}/{b}")
def minute(ticker: str, a: str, b: str):
    return {"results": BY[ticker].bars if ticker in BY else []}


# ------------------------------------------------------------------ stream
def emit_agg(t: Tk, now: float, new_p: float, v: int) -> dict:
    o = t.price
    t.price = round(max(0.2, new_p), 4)
    t.av += v
    ms = int(now) * 1000
    msg = {
        "ev": "A", "sym": t.name, "v": v, "av": t.av,
        "o": round(o, 4), "c": t.price,
        "h": round(max(o, t.price), 4), "l": round(min(o, t.price), 4),
        "s": ms, "e": ms + 1000,
    }
    if et_min(now) >= 570:
        msg["op"] = round(t.open, 4)
    return msg


def step(t: Tk, now: float) -> list[dict]:
    out = []
    elapsed = now - SIM_START

    # Scripted SMB Capital moments
    if t.name == "JEM":
        if t.halt_until:
            if now < t.halt_until:
                return out
            t.halt_until = 0.0
            out.append({"ev": "LULD", "T": "JEM", "h": 7.80, "l": 6.40, "i": [18], "z": 3, "t": int(now * 1000)})
            out.append(emit_agg(t, now, 7.65, 320_000))
            return out
        if elapsed >= 25 and "JEM_BO" not in EVENTS_FIRED:
            EVENTS_FIRED.add("JEM_BO")
            out.append(emit_agg(t, now, 6.35, 560_000))
            return out
        if elapsed >= 55 and "JEM_HALT" not in EVENTS_FIRED:
            EVENTS_FIRED.add("JEM_HALT")
            out.append(emit_agg(t, now, 7.09, 410_000))
            t.halt_until = now + 20
            out.append({"ev": "LULD", "T": "JEM", "h": 7.10, "l": 5.80, "i": [17], "z": 3, "t": int(now * 1000)})
            return out
        if elapsed < 25:
            out.append(emit_agg(t, now, 5.72 + random.uniform(-0.04, 0.04), 800))
            return out

    if t.name == "XHG":
        if elapsed >= 75 and "XHG_BO" not in EVENTS_FIRED:
            EVENTS_FIRED.add("XHG_BO")
            out.append(emit_agg(t, now, 5.18, 680_000))
            return out
        if elapsed < 75:
            out.append(emit_agg(t, now, 4.70 + random.uniform(-0.03, 0.03), 700))
            return out

    if t.name == "AKAN":
        if elapsed >= 110 and "AKAN_BO" not in EVENTS_FIRED:
            EVENTS_FIRED.add("AKAN_BO")
            out.append(emit_agg(t, now, 1.18, 920_000))
            return out
        if elapsed < 110:
            out.append(emit_agg(t, now, 1.03 + random.uniform(-0.015, 0.015), 900))
            return out

    active = t.vol_mult > 1
    if random.random() > (0.85 if active else 0.2):
        return out
    o = t.price
    new_p = max(0.2, o * (1 + random.gauss(t.drift, 0.0014 if active else 0.0005)))
    rate = t.avg_vol * t.vol_mult / 23400 * 2.5
    v = max(1, int(random.expovariate(1 / max(rate, 1))))
    out.append(emit_agg(t, now, new_p, v))
    return out


CLIENTS: set[WebSocket] = set()


async def producer():
    while True:
        await asyncio.sleep(1 - time.time() % 1)
        now = sim_now()
        batch = [m for t in UNIVERSE for m in step(t, now)]
        if batch:
            text = json.dumps(batch)
            for ws in list(CLIENTS):
                try:
                    await ws.send_text(text)
                except Exception:  # noqa: BLE001
                    CLIENTS.discard(ws)


@app.on_event("startup")
async def _start():
    asyncio.create_task(producer())


@app.websocket("/stocks")
async def stocks(ws: WebSocket):
    await ws.accept()
    await ws.send_text(json.dumps([{"ev": "status", "status": "connected", "message": "Connected Successfully"}]))
    try:
        while True:
            m = json.loads(await ws.receive_text())
            if m.get("action") == "auth":
                await ws.send_text(json.dumps([{"ev": "status", "status": "auth_success", "message": "authenticated"}]))
            elif m.get("action") == "subscribe":
                CLIENTS.add(ws)
                await ws.send_text(json.dumps([{"ev": "status", "status": "success", "message": f"subscribed to: {m.get('params')}"}]))
    except WebSocketDisconnect:
        pass
    finally:
        CLIENTS.discard(ws)


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8601, log_level="warning")
