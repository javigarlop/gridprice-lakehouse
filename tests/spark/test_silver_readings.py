"""Silver readings: dedupe by newest delivery, then rules; checked with chispa."""

from datetime import UTC, date, datetime

import pytest

pytest.importorskip("chispa")

from chispa import assert_df_equality  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from gridprice.rules import load_rules  # noqa: E402
from gridprice.rules.spark import REJECTIONS, passed, with_rejections  # noqa: E402
from gridprice.silver.readings import (  # noqa: E402
    MTUS_PER_YEAR,
    checked_readings,
    latest_deliveries,
)

pytestmark = pytest.mark.spark

MTU = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)
ON_TIME = datetime(2026, 11, 21, 5, 0, tzinfo=UTC)
LATE = datetime(2026, 11, 23, 5, 0, tzinfo=UTC)
# A meter whose mean 15-minute consumption is exactly 0.1 kWh, so the spike limit is 1.5 kWh.
ANNUAL_KWH = 0.1 * MTUS_PER_YEAR
READINGS = "meter_id string, bidding_zone string, mtu_start_utc timestamp, mtu_minutes long, consumption_kwh double, delivered_at_utc timestamp, _source_file string, _ingested_at timestamp"  # noqa: E501


def readings(spark: SparkSession, *rows: tuple[str, float | None, datetime, str]) -> DataFrame:
    """Rows of (meter_id, consumption_kwh, delivered_at_utc, source file), all for MTU."""
    return spark.createDataFrame(
        [(m, "ES", MTU, 15, kwh, at, f"file:/raw/{f}", ON_TIME) for m, kwh, at, f in rows],
        READINGS,
    )


def meters(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [("M1", 2.0 * ANNUAL_KWH, date(2026, 11, 1)), ("M1", ANNUAL_KWH, date(2026, 11, 22))],
        "meter_id string, expected_annual_kwh double, snapshot_date date",
    )


def rejections(spark: SparkSession, *rows: tuple[str, float | None, datetime, str]) -> list:
    checked = checked_readings(readings(spark, *rows), meters(spark), load_rules("readings"))
    return [row[REJECTIONS] for row in checked.orderBy("meter_id").collect()]


def test_newest_delivery_wins(spark: SparkSession) -> None:
    result = latest_deliveries(readings(spark, ("M1", 0.2, ON_TIME, "a"), ("M1", 0.3, LATE, "b")))
    assert_df_equality(result, readings(spark, ("M1", 0.3, LATE, "b")), ignore_row_order=True)


def test_exact_duplicates_keep_one_row_by_source_file(spark: SparkSession) -> None:
    twice = readings(spark, ("M1", 0.2, ON_TIME, "a"), ("M1", 0.2, ON_TIME, "b"))
    result = latest_deliveries(twice)
    assert_df_equality(result, readings(spark, ("M1", 0.2, ON_TIME, "b")))


def test_correction_that_fixes_a_negative_value_passes(spark: SparkSession) -> None:
    assert rejections(spark, ("M1", -0.2, ON_TIME, "a"), ("M1", 0.2, LATE, "b")) == [[]]


def test_correction_that_breaks_a_good_value_is_quarantined(spark: SparkSession) -> None:
    assert rejections(spark, ("M1", 0.2, ON_TIME, "a"), ("M1", -0.2, LATE, "b")) == [
        ["consumption_not_negative"]
    ]


def test_spike_limit_uses_the_latest_meter_snapshot(spark: SparkSession) -> None:
    # 1.5 kWh is 15x the latest snapshot's mean (0.1); 1.6 breaks it. With the older snapshot's
    # mean (0.2), both would pass.
    ok = rejections(spark, ("M1", 1.5, ON_TIME, "a"))
    spike = rejections(spark, ("M1", 1.6, ON_TIME, "a"))
    assert (ok, spike) == ([[]], [["consumption_not_spike"]])


def test_unknown_meter_breaks_only_meter_known(spark: SparkSession) -> None:
    assert rejections(spark, ("M9", 999.0, ON_TIME, "a")) == [["meter_known"]]


def test_missing_consumption_breaks_only_consumption_present(spark: SparkSession) -> None:
    assert rejections(spark, ("M1", None, ON_TIME, "a")) == [["consumption_present"]]


def test_every_broken_rule_is_listed_in_file_order(spark: SparkSession) -> None:
    rules = load_rules("readings")
    df = spark.createDataFrame([(None, -1.0)], "_meter_mean_kwh double, consumption_kwh double")
    row = with_rejections(df, rules).first()
    assert row is not None
    assert row[REJECTIONS] == ["meter_known", "consumption_not_negative"]
    assert with_rejections(df, rules).where(passed()).count() == 0
