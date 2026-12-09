"""Synthetic day-ahead prices for the twin in CI (ADR 0019)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from gridprice.ingestion import entsoe
from gridprice.ingestion.synthetic.prices import SyntheticPriceClient


def _day(zone: str, day: date, seed: int = 1) -> pd.DataFrame:
    return entsoe.fetch_day(
        SyntheticPriceClient(seed), zone, day, pd.Timestamp("2026-12-09T13:30Z")
    )


@pytest.mark.parametrize(
    ("day", "rows"), [(date(2026, 12, 9), 96), (date(2026, 3, 29), 92), (date(2026, 10, 25), 100)]
)
def test_quarter_hours_pass_the_real_checks_including_dst_days(day: date, rows: int) -> None:
    frame = _day("ES", day)

    assert len(frame) == rows
    assert set(frame["mtu_minutes"]) == {15}


def test_a_day_is_the_same_whenever_it_is_generated() -> None:
    first = _day("NL", date(2026, 12, 9))
    again = _day("NL", date(2026, 12, 9))

    assert first["price_eur_mwh"].tolist() == again["price_eur_mwh"].tolist()
    assert (
        _day("DE_LU", date(2026, 12, 9))["price_eur_mwh"].tolist()
        != first["price_eur_mwh"].tolist()
    )


def test_evening_peak_above_the_solar_dip() -> None:
    frame = _day("DE_LU", date(2026, 12, 9)).set_index("mtu_start_utc")["price_eur_mwh"]

    evening = frame.between_time("17:00", "19:45").mean()  # 18:00-20:45 CET
    midday = frame.between_time("12:00", "14:45").mean()
    assert evening > midday > 0


def test_main_writes_synthetic_prices_without_a_token(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("ENTSOE_API_KEY", raising=False)

    code = entsoe.main(
        ["--synthetic", "--date", "2026-12-08", "--days", "2", "--out", str(tmp_path)]
    )

    assert code == 0
    files = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*.parquet"))
    assert files == [
        f"prices/{zone}/{day}.parquet"
        for zone in ("DE_LU", "ES", "NL")
        for day in ("2026-12-08", "2026-12-09")
    ]
