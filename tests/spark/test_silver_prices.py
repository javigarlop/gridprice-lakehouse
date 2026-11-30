"""Silver prices: newest fetch per day, rules, DST days and 15-minute MTUs."""

from collections import Counter
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

pytest.importorskip("chispa")

from chispa import assert_df_equality  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from gridprice.rules import load_rules  # noqa: E402
from gridprice.rules.spark import REJECTIONS, passed  # noqa: E402
from gridprice.silver.prices import (  # noqa: E402
    MARKET_TZ,
    checked_prices,
    day_minutes,
    latest_fetches,
    to_15_minutes,
)

pytestmark = pytest.mark.spark

SPRING = date(2026, 3, 29)  # 23 hours in CET/CEST
AUTUMN = date(2026, 10, 25)  # 25 hours
NORMAL = date(2026, 11, 20)
EARLY = datetime(2026, 11, 19, 12, 0, tzinfo=UTC)
LATE = datetime(2026, 11, 22, 12, 0, tzinfo=UTC)
PRICES = "bidding_zone string, delivery_date date, mtu_start_utc timestamp, mtu_minutes long, price_eur_mwh double, fetched_at_utc timestamp, run string, _source_file string, _source_modified_at timestamp, _ingested_at timestamp"  # noqa: E501

Row = tuple[object, ...]


def mtu_starts(day: date, minutes: int) -> Iterator[datetime]:
    """The UTC start of every MTU of a delivery day, as the fetcher writes them."""
    start = datetime(day.year, day.month, day.day, tzinfo=ZoneInfo(MARKET_TZ)).astimezone(UTC)
    end = (
        datetime.combine(day + timedelta(days=1), datetime.min.time(), ZoneInfo(MARKET_TZ))
    ).astimezone(UTC)
    while start < end:
        yield start
        start += timedelta(minutes=minutes)


def fetch(
    day: date,
    minutes: int = 15,
    *,
    zone: str = "ES",
    at: datetime = EARLY,
    file: str = "a",
) -> list[Row]:
    """One fetched file: a full delivery day, MTU i priced at 50 + i EUR/MWh."""
    return [
        (zone, day, start, minutes, 50.0 + i, at, "r", f"file:/raw/{file}", at, at)
        for i, start in enumerate(mtu_starts(day, minutes))
    ]


def frame(spark: SparkSession, rows: list[Row]) -> DataFrame:
    return spark.createDataFrame(rows, PRICES)


def checked(spark: SparkSession, rows: list[Row]) -> DataFrame:
    return checked_prices(frame(spark, rows), load_rules("prices"))


def rejections(spark: SparkSession, rows: list[Row]) -> Counter[tuple[str, ...]]:
    """How many rows break which rules."""
    return Counter(tuple(row[REJECTIONS]) for row in checked(spark, rows).collect())


def silver(spark: SparkSession, rows: list[Row]) -> DataFrame:
    return to_15_minutes(checked(spark, rows).where(passed()))


def test_delivery_day_length_follows_dst(spark: SparkSession) -> None:
    days = spark.createDataFrame([(SPRING,), (AUTUMN,), (NORMAL,)], "d date")
    lengths = [row[0] for row in days.select(day_minutes(F.col("d"))).collect()]
    assert lengths == [23 * 60, 25 * 60, 24 * 60]


@pytest.mark.parametrize(("day", "mtus"), [(SPRING, 92), (AUTUMN, 100), (NORMAL, 96)])
def test_complete_15_minute_days_pass(spark: SparkSession, day: date, mtus: int) -> None:
    assert rejections(spark, fetch(day)) == {(): mtus}


@pytest.mark.parametrize(("day", "hours"), [(SPRING, 23), (AUTUMN, 25), (NORMAL, 24)])
def test_60_minute_days_become_15_minute_mtus(spark: SparkSession, day: date, hours: int) -> None:
    result = silver(spark, fetch(day, 60)).orderBy("mtu_start_utc").collect()
    assert len(result) == hours * 4
    assert {row.mtu_minutes for row in result} == {15}
    assert {row.source_mtu_minutes for row in result} == {60}
    # Each hour's price is repeated in its four quarters.
    assert [row.price_eur_mwh for row in result[:5]] == [50.0] * 4 + [51.0]
    starts = [row.mtu_start_utc for row in result]
    assert all(b - a == timedelta(minutes=15) for a, b in zip(starts, starts[1:], strict=False))


def test_autumn_day_has_the_repeated_local_hour_twice(spark: SparkSession) -> None:
    local = [row.mtu_start_local for row in silver(spark, fetch(AUTUMN)).collect()]
    two_am = [t for t in local if t.hour == 2]
    assert len(two_am) == 8
    assert len(set(two_am)) == 4


def test_spring_day_has_no_local_two_am(spark: SparkSession) -> None:
    local = [row.mtu_start_local for row in silver(spark, fetch(SPRING)).collect()]
    assert len(local) == 92
    assert not [t for t in local if t.hour == 2]
    assert min(local) == datetime(2026, 3, 29, 0, 0)
    assert max(local) == datetime(2026, 3, 29, 23, 45)


def test_local_time_is_the_zones_wall_clock(spark: SparkSession) -> None:
    first = silver(spark, fetch(NORMAL, zone="DE_LU")).orderBy("mtu_start_utc").first()
    assert first is not None
    assert first.mtu_start_utc == datetime(2026, 11, 19, 23, 0)  # collected in session UTC
    assert first.mtu_start_local == datetime(2026, 11, 20, 0, 0)


def test_local_time_does_not_depend_on_the_session_time_zone(spark: SparkSession) -> None:
    expected = silver(spark, fetch(AUTUMN)).select("mtu_start_local").collect()
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        actual = silver(spark, fetch(AUTUMN)).select("mtu_start_local").collect()
        assert rejections(spark, fetch(AUTUMN)) == {(): 100}
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert actual == expected


def test_newest_fetch_replaces_the_whole_day(spark: SparkSession) -> None:
    # The old fetch is hourly, the re-fetch in 15 minutes: no hourly row may survive.
    old = fetch(NORMAL, 60, at=EARLY, file="old")
    new = fetch(NORMAL, 15, at=LATE, file="new")
    result = latest_fetches(frame(spark, old + new))
    assert_df_equality(result, frame(spark, new), ignore_row_order=True)


def test_same_fetch_time_keeps_one_file_by_path(spark: SparkSession) -> None:
    twice = fetch(NORMAL, file="a") + fetch(NORMAL, file="b")
    result = latest_fetches(frame(spark, twice))
    assert_df_equality(result, frame(spark, fetch(NORMAL, file="b")), ignore_row_order=True)


def test_other_days_and_zones_keep_their_own_fetch(spark: SparkSession) -> None:
    rows = fetch(NORMAL, at=LATE) + fetch(AUTUMN, at=EARLY) + fetch(NORMAL, zone="NL", at=EARLY)
    assert latest_fetches(frame(spark, rows)).count() == 96 + 100 + 96


def test_a_missing_mtu_quarantines_the_whole_day(spark: SparkSession) -> None:
    gap = fetch(NORMAL)[:-1]
    assert rejections(spark, gap) == {("day_complete",): 95}


def test_a_day_with_the_wrong_dst_length_is_incomplete(spark: SparkSession) -> None:
    # 24 hourly MTUs for the 25-hour autumn day: a fetcher that ignores DST stops an hour early.
    assert rejections(spark, fetch(AUTUMN, 60)[:24]) == {("day_complete",): 24}


def test_mtu_outside_its_delivery_day_is_rejected(spark: SparkSession) -> None:
    rows = fetch(NORMAL)
    zone, day, start, *rest = rows[0]
    rows[0] = (zone, day, start - timedelta(minutes=15), *rest)
    counts = rejections(spark, rows)
    assert counts[("mtu_in_delivery_day",)] == 1
    assert counts[()] == 95


@pytest.mark.parametrize(
    ("change", "rule"),
    [
        ({4: None}, "price_present"),
        ({4: 40_000.0}, "price_plausible"),
        ({4: -1_500.0}, "price_plausible"),
    ],
)
def test_bad_rows_break_their_rule(
    spark: SparkSession, change: dict[int, object], rule: str
) -> None:
    rows = fetch(NORMAL)
    rows[0] = tuple(change.get(i, value) for i, value in enumerate(rows[0]))
    assert rejections(spark, rows) == {(rule,): 1, (): 95}


def test_unknown_zone_is_rejected(spark: SparkSession) -> None:
    assert rejections(spark, fetch(NORMAL, zone="XX")) == {("zone_known",): 96}


def test_unknown_resolution_is_rejected(spark: SparkSession) -> None:
    counts = rejections(spark, fetch(NORMAL, 30))
    assert counts == {("resolution_known",): 48}


def test_extreme_but_real_prices_pass(spark: SparkSession) -> None:
    rows = fetch(NORMAL)
    rows[0] = (*rows[0][:4], -600.0, *rows[0][5:])
    rows[1] = (*rows[1][:4], 4_000.0, *rows[1][5:])
    assert rejections(spark, rows) == {(): 96}
