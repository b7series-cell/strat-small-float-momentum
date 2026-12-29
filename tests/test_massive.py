"""Unit tests for MassiveRest reference parsing edge cases."""
import asyncio
import json

from app.massive import MassiveRest


def test_floats_skips_missing_ticker_and_picks_latest_date(tmp_path):
    rest = MassiveRest("test-key", "https://example.invalid", tmp_path)

    async def fake_paged(url, params):
        assert url == "/stocks/vX/float"
        return [
            {"free_float": 1_000_000, "effective_date": "2026-12-01"},  # missing ticker
            {"ticker": "NOFL", "free_float": 0, "effective_date": "2026-12-01"},  # zero/empty
            {"ticker": "JEM", "free_float": 4_000_000, "effective_date": "2026-01-01"},
            {"ticker": "JEM", "free_float": 3_200_000, "effective_date": "2026-12-01"},
            {"ticker": "JEM", "free_float": 3_900_000, "effective_date": "2026-06-01"},
            {"ticker": "XHG", "free_float": 6_800_000},
        ]

    rest._paged = fake_paged  # type: ignore[method-assign]

    async def run():
        try:
            out = await rest.floats("2026-12-28")
            assert out == {"JEM": 3_200_000.0, "XHG": 6_800_000.0}
            # Cached to disk
            cached = json.loads((tmp_path / "float_2026-12-28.json").read_text(encoding="utf-8"))
            assert cached == out
        finally:
            await rest.close()

    asyncio.run(run())


def test_grouped_daily_skips_rows_missing_symbol(tmp_path):
    rest = MassiveRest("test-key", "https://example.invalid", tmp_path)

    async def fake_get(url, params=None):
        return {
            "results": [
                {"v": 100, "h": 2.0, "c": 1.8},  # missing T
                {"T": "AAA", "v": 500_000, "h": 4.2, "c": 4.0},
            ]
        }

    rest._get = fake_get  # type: ignore[method-assign]

    async def run():
        try:
            out = await rest.grouped_daily("2026-12-24")
            assert out == {"AAA": [500_000, 4.2, 4.0]}
        finally:
            await rest.close()

    asyncio.run(run())
