import os
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest
import requests
from entsoe.exceptions import NoMatchingDataError

from gridprice.ingestion import entsoe

FETCHED_AT = datetime(2026, 11, 24, 13, 0, tzinfo=UTC)


class FakeClient:
    """Returns a price per MTU, plus one at `end` as entsoe-py does."""

    def __init__(self, freq: str = "15min", drop: int | None = None) -> None:
        self.freq = freq
        self.drop = drop
        self.calls: list[tuple[str, pd.Timestamp, pd.Timestamp]] = []

    def query_day_ahead_prices(
        self, country_code: str, start: pd.Timestamp, end: pd.Timestamp
    ) -> pd.Series:
        self.calls.append((country_code, start, end))
        index = pd.date_range(start, end, freq=self.freq, inclusive="both")
        prices = pd.Series(range(len(index)), index=index, dtype="float64")
        return prices.drop(prices.index[self.drop]) if self.drop is not None else prices


@pytest.mark.parametrize(
    ("day", "rows"),
    [
        (date(2026, 11, 23), 96),  # normal day
        (date(2026, 10, 25), 100),  # autumn clock change: 25 hours
        (date(2026, 3, 29), 92),  # spring clock change: 23 hours
    ],
)
def test_one_row_per_quarter_hour_including_dst_days(day: date, rows: int) -> None:
    frame = entsoe.fetch_day(FakeClient(), "NL", day, FETCHED_AT)

    assert len(frame) == rows
    assert set(frame["mtu_minutes"]) == {15}
    assert frame["mtu_start_utc"].is_unique
    assert frame["mtu_start_utc"].is_monotonic_increasing


def test_hourly_history_keeps_its_resolution() -> None:
    frame = entsoe.fetch_day(FakeClient(freq="60min"), "ES", date(2025, 9, 29), FETCHED_AT)

    assert len(frame) == 24
    assert set(frame["mtu_minutes"]) == {60}


def test_window_is_the_market_day_stored_in_utc() -> None:
    client = FakeClient()
    frame = entsoe.fetch_day(client, "DE_LU", date(2026, 11, 23), FETCHED_AT)

    assert client.calls[0][1] == pd.Timestamp("2026-11-23", tz="Europe/Brussels")
    assert frame["mtu_start_utc"].iat[0] == pd.Timestamp("2026-11-22 23:00", tz="UTC")
    assert frame["mtu_start_utc"].iat[-1] == pd.Timestamp("2026-11-23 22:45", tz="UTC")


def test_columns_and_metadata() -> None:
    frame = entsoe.fetch_day(FakeClient(), "ES", date(2026, 11, 23), FETCHED_AT)

    assert list(frame.columns) == [
        "bidding_zone",
        "delivery_date",
        "mtu_start_utc",
        "mtu_minutes",
        "price_eur_mwh",
        "fetched_at_utc",
    ]
    assert set(frame["bidding_zone"]) == {"ES"}
    assert set(frame["delivery_date"]) == {date(2026, 11, 23)}
    assert frame["fetched_at_utc"].iat[0] == pd.Timestamp(FETCHED_AT)


def test_missing_mtu_is_rejected() -> None:
    client = FakeClient(drop=10)
    day = date(2026, 11, 23)

    with pytest.raises(ValueError, match="gap"):
        entsoe.fetch_day(client, "ES", day, FETCHED_AT)


def test_day_without_prices_in_its_window_is_rejected() -> None:
    outside = pd.Series([1.0], index=pd.DatetimeIndex(["2026-11-25"], tz="Europe/Brussels"))
    day = date(2026, 11, 23)

    with pytest.raises(ValueError, match="no prices"):
        entsoe.to_frame(outside, "ES", day, FETCHED_AT)


class GapClient(FakeClient):
    """Like ENTSO-E on 2026-11-29: nothing for NL on 2026-11-21, only the next midnight."""

    def query_day_ahead_prices(
        self, country_code: str, start: pd.Timestamp, end: pd.Timestamp
    ) -> pd.Series:
        if country_code == "NL" and start.date() == date(2026, 11, 21):
            return pd.Series([1.0], index=pd.DatetimeIndex([end]))
        return super().query_day_ahead_prices(country_code, start, end)


def test_a_missing_zone_day_is_skipped_and_reported(tmp_path: Path) -> None:
    days = [date(2026, 11, 21), date(2026, 11, 22)]

    with pytest.raises(entsoe.MissingPricesError) as raised:
        entsoe.run(GapClient(), days, ["ES", "NL"], tmp_path)

    assert raised.value.missing == [("NL", date(2026, 11, 21))]
    assert "NL 2026-11-21" in str(raised.value)
    written = sorted(p.relative_to(tmp_path).as_posix() for p in raised.value.written)
    assert written == [
        "prices/ES/2026-11-21.parquet",
        "prices/ES/2026-11-22.parquet",
        "prices/NL/2026-11-22.parquet",
    ]
    assert len(list(tmp_path.rglob("*.parquet"))) == 3


def test_main_fails_after_writing_the_other_days(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("ENTSOE_API_KEY", "test-token")
    monkeypatch.setattr("entsoe.entsoe.EntsoePandasClient", lambda **_: GapClient())
    args = ["--date", "2026-11-21", "--zones", "ES", "NL", "--out", str(tmp_path)]

    assert entsoe.main(args) == 1
    assert (tmp_path / "prices/ES/2026-11-21.parquet").exists()


class UnpublishedClient(FakeClient):
    """Like ENTSO-E on 2026-12-01 before 12:45 CET: "No matching data found" for ES."""

    def query_day_ahead_prices(
        self, country_code: str, start: pd.Timestamp, end: pd.Timestamp
    ) -> pd.Series:
        if country_code == "ES":
            raise NoMatchingDataError
        return super().query_day_ahead_prices(country_code, start, end)


def test_a_day_not_yet_published_is_skipped_not_a_crash(tmp_path: Path) -> None:
    day = date(2026, 12, 2)

    with pytest.raises(entsoe.MissingPricesError) as raised:
        entsoe.run(UnpublishedClient(), [day], ["ES", "NL"], tmp_path)

    assert raised.value.missing == [("ES", day)]
    assert [p.relative_to(tmp_path).as_posix() for p in raised.value.written] == [
        "prices/NL/2026-12-02.parquet"
    ]


def test_main_logs_entsoes_reason_for_an_http_error_without_the_token(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    response = requests.Response()
    response.status_code = 403
    response._content = b"<Reason><text>Token test-token is not allowed</text></Reason>"

    class ForbiddenClient:
        def query_day_ahead_prices(self, *_: object) -> pd.Series:
            raise requests.HTTPError("403 Client Error: Forbidden", response=response)

    monkeypatch.setenv("ENTSOE_API_KEY", "test-token")
    monkeypatch.setattr("entsoe.entsoe.EntsoePandasClient", lambda **_: ForbiddenClient())

    assert entsoe.main(["--date", "2026-12-01", "--out", str(tmp_path)]) == 1
    assert "Token <hidden> is not allowed" in caplog.text
    assert "test-token" not in caplog.text


def test_a_gap_inside_a_day_still_stops_the_run(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="gap"):
        entsoe.run(FakeClient(drop=10), [date(2026, 11, 23)], ["ES"], tmp_path)


def test_rerun_overwrites_the_same_file(tmp_path: Path) -> None:
    days = [date(2026, 11, 23)]
    first = entsoe.run(FakeClient(), days, ["ES"], tmp_path)
    second = entsoe.run(FakeClient(), days, ["ES"], tmp_path)

    assert first == second
    assert first[0] == tmp_path / "prices/ES/2026-11-23.parquet"
    assert len(pd.read_parquet(first[0])) == 96
    assert len(list(tmp_path.rglob("*.parquet"))) == 1


def test_landing_file_has_the_fixed_schema(tmp_path: Path) -> None:
    [path] = entsoe.run(FakeClient(), [date(2026, 11, 23)], ["ES"], tmp_path)

    assert pq.read_schema(path).remove_metadata() == entsoe.LANDING_SCHEMA


def test_run_writes_one_file_per_zone_and_day(tmp_path: Path) -> None:
    days = [date(2026, 11, 23), date(2026, 11, 24)]
    paths = entsoe.run(FakeClient(), days, entsoe.ZONES, tmp_path)

    assert len(paths) == 6
    # The whole folder reads back as one table, with no columns duplicated from the paths.
    combined = pd.read_parquet(tmp_path / "prices")
    assert len(combined) == 6 * 96
    assert list(combined.columns) == list(pd.read_parquet(paths[0]).columns)


def test_args_default_to_tomorrow_for_all_zones() -> None:
    args = entsoe.parse_args([])

    assert args.date is None
    assert args.days == 1
    assert args.zones == list(entsoe.ZONES)
    assert entsoe.tomorrow_in_market() > pd.Timestamp.now(tz="Europe/Brussels").date()


def test_main_uses_the_real_client(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    created: list[dict[str, object]] = []

    class StubClient(FakeClient):
        def __init__(self, **kwargs: object) -> None:
            created.append(kwargs)
            super().__init__()

    monkeypatch.setenv("ENTSOE_API_KEY", "test-token")
    monkeypatch.setattr("entsoe.entsoe.EntsoePandasClient", StubClient)

    assert entsoe.main(["--date", "2026-11-23", "--zones", "ES", "--out", str(tmp_path)]) == 0
    assert created[0]["api_key"] == "test-token"
    assert len(list(tmp_path.rglob("*.parquet"))) == 1


@pytest.mark.entsoe
@pytest.mark.skipif(not os.environ.get("ENTSOE_API_KEY"), reason="needs ENTSOE_API_KEY")
@pytest.mark.parametrize(
    ("day", "rows"),
    [(date(2026, 11, 23), 96), (date(2026, 10, 25), 100), (date(2026, 3, 29), 92)],
)
def test_live_api_returns_quarter_hours(day: date, rows: int) -> None:
    from entsoe.entsoe import EntsoePandasClient  # noqa: PLC0415

    client = EntsoePandasClient(api_key=os.environ["ENTSOE_API_KEY"], timeout=60)
    frame = entsoe.fetch_day(client, "ES", day, FETCHED_AT)

    assert len(frame) == rows
