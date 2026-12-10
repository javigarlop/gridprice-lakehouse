"""The quarantine share counts the newest delivery day only, across Silver and its quarantine."""

from datetime import UTC, date, datetime

import pytest
from pyspark.sql import DataFrame, SparkSession

from gridprice.silver.quarantine_gate import QuarantineShare, newest_delivery_share

pytestmark = pytest.mark.spark

SCHEMA = "meter_id string, delivered_at_utc timestamp"
OLD = datetime(2026, 12, 8, 5, 0, tzinfo=UTC)
NEW = datetime(2026, 12, 9, 5, 0, tzinfo=UTC)
NEW_LATER = datetime(2026, 12, 9, 23, 0, tzinfo=UTC)


def rows(spark: SparkSession, *delivered: datetime) -> DataFrame:
    return spark.createDataFrame([(f"M{i}", at) for i, at in enumerate(delivered)], SCHEMA)


def test_older_deliveries_do_not_dilute_the_newest_one(spark: SparkSession) -> None:
    silver = rows(spark, *[OLD] * 100, NEW, NEW_LATER)
    quarantine = rows(spark, OLD, NEW)
    assert newest_delivery_share(silver, quarantine) == QuarantineShare(date(2026, 12, 9), 2, 1)


def test_a_delivery_quarantined_entirely_still_counts_as_newest(spark: SparkSession) -> None:
    share = newest_delivery_share(rows(spark, OLD), rows(spark, NEW, NEW))
    assert share == QuarantineShare(date(2026, 12, 9), 0, 2)
    assert share.pct == 100.0


def test_no_rows_at_all_is_a_zero_share(spark: SparkSession) -> None:
    assert newest_delivery_share(rows(spark), rows(spark)) == QuarantineShare(None, 0, 0)
