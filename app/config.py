"""Settings. Everything is read from environment variables / the .env file.

Never hard-code or log API keys, secrets, or tokens.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


def _load_shared_webull() -> None:
    """Reuse existing Webull key and conf/ token directory without copying secrets."""
    if os.environ.get("WEBULL_APP_KEY", "").strip():
        return
    shared_raw = os.environ.get("WEBULL_SHARED_DIR", "").strip()
    shared = Path(shared_raw) if shared_raw else Path(r"C:\Claude\webull_test")
    env_file = shared / ".env"
    if not env_file.exists():
        return
    try:
        from dotenv import dotenv_values
        values = dotenv_values(env_file)
    except Exception:  # noqa: BLE001
        values = {}
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, _, v = line.partition("=")
            values[k.strip()] = v.strip().strip('"').strip("'")
    for name in ("WEBULL_APP_KEY", "WEBULL_APP_SECRET", "WEBULL_REGION"):
        val = values.get(name)
        if val and not os.environ.get(name, "").strip():
            os.environ[name] = str(val).strip()
    conf_dir = shared / "conf"
    if conf_dir.is_dir():
        os.environ.setdefault("WEBULL_TOKEN_DIR", str(conf_dir))


_load_dotenv(ROOT / ".env")
_load_shared_webull()


def _f(name: str, default: float) -> float:
    val = os.environ.get(name, "").strip()
    return float(val) if val else float(default)


def _i(name: str, default: int) -> int:
    val = os.environ.get(name, "").strip()
    return int(float(val)) if val else int(default)


def _b(name: str, default: bool) -> bool:
    val = os.environ.get(name, "").strip()
    return (val or str(default)).lower() in ("1", "true", "yes", "on")


def _s(name: str, default: str = "") -> str:
    val = os.environ.get(name, "").strip()
    return val if val else default


def _default_ws_url() -> str:
    explicit = os.environ.get("MASSIVE_WS_URL", "").strip()
    if explicit:
        return explicit
    delayed = _b("MASSIVE_DELAYED", True)
    return "wss://delayed.massive.com/stocks" if delayed else "wss://socket.massive.com/stocks"


@dataclass
class ScanSettings:
    """Scan and indicator thresholds. Override any of them in .env (same name, upper case)."""

    # Security types to scan (Massive ticker types). CS = common stock, ADRC = ADR.
    types: tuple = ("CS", "ADRC")

    # --- Original Stock Scanner: Small cap high-of-day momentum ---
    hod_min_price: float = field(default_factory=lambda: _f("HOD_MIN_PRICE", 1.0))
    hod_max_price: float = field(default_factory=lambda: _f("HOD_MAX_PRICE", 20.0))
    hod_max_float: float = field(default_factory=lambda: _f("HOD_MAX_FLOAT", 50_000_000))
    hod_allow_unknown_float: bool = field(default_factory=lambda: _b("HOD_ALLOW_UNKNOWN_FLOAT", True))
    hod_min_change_pct: float = field(default_factory=lambda: _f("HOD_MIN_CHANGE_PCT", 5.0))
    hod_min_rvol: float = field(default_factory=lambda: _f("HOD_MIN_RVOL", 2.0))
    hod_min_volume: int = field(default_factory=lambda: _i("HOD_MIN_VOLUME", 50_000))
    hod_min_vol_5m: int = field(default_factory=lambda: _i("HOD_MIN_VOL_5M", 10_000))
    hod_merge_seconds: int = field(default_factory=lambda: _i("HOD_MERGE_SECONDS", 5))

    # --- Original Stock Scanner: Gappers ---
    gap_min_price: float = field(default_factory=lambda: _f("GAP_MIN_PRICE", 1.0))
    gap_min_pct: float = field(default_factory=lambda: _f("GAP_MIN_PCT", 4.0))
    gap_min_volume: int = field(default_factory=lambda: _i("GAP_MIN_VOLUME", 50_000))
    gap_rows: int = field(default_factory=lambda: _i("GAP_ROWS", 30))

    # --- Original Stock Scanner: Pre-market-high break (9:30-9:45 ET) ---
    pmh_min_price: float = field(default_factory=lambda: _f("PMH_MIN_PRICE", 1.0))
    pmh_min_avg_volume: int = field(default_factory=lambda: _i("PMH_MIN_AVG_VOLUME", 300_000))
    pmh_min_rvol: float = field(default_factory=lambda: _f("PMH_MIN_RVOL", 1.5))
    pmh_bar_vol_mult: float = field(default_factory=lambda: _f("PMH_BAR_VOL_MULT", 2.0))
    pmh_window_minutes: int = field(default_factory=lambda: _i("PMH_WINDOW_MINUTES", 15))

    # Share of a normal day's volume expected to be done by the 9:30 open.
    premarket_volume_share: float = field(default_factory=lambda: _f("PREMARKET_VOLUME_SHARE", 0.03))

    # --- Video Scanner 1: Premarket Low-Float Movers ---
    pm_min_price: float = field(default_factory=lambda: _f("PM_MIN_PRICE", 1.0))
    pm_max_price: float = field(default_factory=lambda: _f("PM_MAX_PRICE", 20.0))
    pm_min_chg_pct: float = field(default_factory=lambda: _f("PM_MIN_CHG_PCT", 20.0))
    pm_min_volume: int = field(default_factory=lambda: _i("PM_MIN_VOLUME", 500_000))
    pm_max_float: float = field(default_factory=lambda: _f("PM_MAX_FLOAT", 50_000_000))

    # --- Video Scanner 2: Relative Volume (simple day vol / 20d avg vol) ---
    rvol_scan_min_price: float = field(default_factory=lambda: _f("RVOL_SCAN_MIN_PRICE", 1.0))
    rvol_scan_max_price: float = field(default_factory=lambda: _f("RVOL_SCAN_MAX_PRICE", 20.0))
    rvol_scan_min_chg_pct: float = field(default_factory=lambda: _f("RVOL_SCAN_MIN_CHG_PCT", 25.0))
    rvol_scan_min_volume: int = field(default_factory=lambda: _i("RVOL_SCAN_MIN_VOLUME", 1_000_000))
    rvol_scan_min_rvol: float = field(default_factory=lambda: _f("RVOL_SCAN_MIN_RVOL", 5.0))

    # --- Video Scanner 3: Near High of Day Above VWAP ---
    nh_min_price: float = field(default_factory=lambda: _f("NH_MIN_PRICE", 1.0))
    nh_max_price: float = field(default_factory=lambda: _f("NH_MAX_PRICE", 20.0))
    nh_min_chg_pct: float = field(default_factory=lambda: _f("NH_MIN_CHG_PCT", 20.0))
    nh_min_volume: int = field(default_factory=lambda: _i("NH_MIN_VOLUME", 2_000_000))
    nh_max_dist_hod_pct: float = field(default_factory=lambda: _f("NH_MAX_DIST_HOD_PCT", 20.0))

    # --- Indicator: Consolidation Base & Volume-Confirmed Breakout ---
    base_min_bars: int = field(default_factory=lambda: _i("BASE_MIN_BARS", 8))
    base_max_bars: int = field(default_factory=lambda: _i("BASE_MAX_BARS", 60))
    base_max_range_pct: float = field(default_factory=lambda: _f("BASE_MAX_RANGE_PCT", 15.0))
    base_min_vwap_hold_pct: float = field(default_factory=lambda: _f("BASE_MIN_VWAP_HOLD_PCT", 80.0))
    base_vol_decline_max_ratio: float = field(default_factory=lambda: _f("BASE_VOL_DECLINE_MAX_RATIO", 0.85))
    breakout_vol_mult: float = field(default_factory=lambda: _f("BREAKOUT_VOL_MULT", 2.5))
    breakout_tick_offset: float = field(default_factory=lambda: _f("BREAKOUT_TICK_OFFSET", 0.01))
    default_risk_budget: float = field(default_factory=lambda: _f("DEFAULT_RISK_BUDGET", 50.0))


@dataclass
class Settings:
    data_provider: str = field(default_factory=lambda: _s("DATA_PROVIDER", "webull").lower())
    # Webull OpenAPI
    webull_app_key: str = field(default_factory=lambda: _s("WEBULL_APP_KEY"), repr=False)
    webull_app_secret: str = field(default_factory=lambda: _s("WEBULL_APP_SECRET"), repr=False)
    webull_region: str = field(default_factory=lambda: _s("WEBULL_REGION", "us"))
    webull_endpoint: str = field(default_factory=lambda: _s("WEBULL_ENDPOINT", "api.webull.com"))
    webull_stream_host: str = field(default_factory=lambda: _s("WEBULL_STREAM_HOST", "data-api.webull.com"))
    webull_token_dir: str = field(default_factory=lambda: _s("WEBULL_TOKEN_DIR", str(ROOT / "conf")))
    snapshot_calls_per_min: int = field(default_factory=lambda: _i("SNAPSHOT_CALLS_PER_MIN", 120))
    bars_calls_per_min: int = field(default_factory=lambda: _i("BARS_CALLS_PER_MIN", 90))
    poll_seconds: float = field(default_factory=lambda: _f("POLL_SECONDS", 5.0))
    stream_symbols: int = field(default_factory=lambda: _i("STREAM_SYMBOLS", 50))
    # Massive (formerly Polygon.io)
    api_key: str = field(default_factory=lambda: _s("MASSIVE_API_KEY"), repr=False)
    delayed: bool = field(default_factory=lambda: _b("MASSIVE_DELAYED", True))
    delay_minutes: int = field(default_factory=lambda: _i("MASSIVE_DELAY_MINUTES", 15))
    rest_url: str = field(default_factory=lambda: _s("MASSIVE_REST_URL", "https://api.massive.com"))
    ws_url: str = field(default_factory=_default_ws_url)
    # Server
    host: str = field(default_factory=lambda: _s("HOST", "127.0.0.1"))
    port: int = field(default_factory=lambda: _i("PORT", 8600))
    # Password for the dashboard. Required when the site is reachable from the internet.
    app_password: str = field(default_factory=lambda: _s("APP_PASSWORD"), repr=False)
    avg_volume_days: int = field(default_factory=lambda: _i("AVG_VOLUME_DAYS", 20))
    backfill_concurrency: int = field(default_factory=lambda: _i("BACKFILL_CONCURRENCY", 20))
    cache_dir: Path = field(default_factory=lambda: Path(os.environ.get("CACHE_DIR", ROOT / "cache")))
    scan: ScanSettings = field(default_factory=ScanSettings)
