"""Silver readings: the newest delivery per meter and MTU, checked against the rules.

Order matters: deduplicate first, then check. The newest delivery is the meter operator's
current statement for that MTU, so a correction that fixes a bad value passes, and a correction
that breaks a good one is quarantined.
"""

from collections.abc import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from gridprice.rules import Rule
from gridprice.rules.spark import with_rejections
from gridprice.silver import without

KEY = ("meter_id", "mtu_start_utc")
# 365 days of 96 MTUs: the basis of the spike rule's measured threshold (rules/silver.yml).
MTUS_PER_YEAR = 365 * 96
SILVER_COLUMNS = (
    "meter_id",
    "bidding_zone",
    "mtu_start_utc",
    "mtu_minutes",
    "consumption_kwh",
    "delivered_at_utc",
    "_source_file",
    "_ingested_at",
)


def latest_deliveries(readings: DataFrame) -> DataFrame:
    """One row per meter and MTU: the newest ``delivered_at_utc``.

    Exact duplicates share a delivery time; the source file path breaks the tie, so the result
    doesn't depend on the order Spark reads the rows in.
    """
    newest = Window.partitionBy(*KEY).orderBy(
        F.col("delivered_at_utc").desc(), F.col("_source_file").desc()
    )
    ranked = readings.withColumn("_rank", F.row_number().over(newest))
    return without(ranked.where(F.col("_rank") == 1), "_rank")


def meter_means(meters: DataFrame) -> DataFrame:
    """Each meter's mean 15-minute consumption, from its latest snapshot."""
    latest = Window.partitionBy("meter_id").orderBy(F.col("snapshot_date").desc())
    return (
        meters.withColumn("_rank", F.row_number().over(latest))
        .where(F.col("_rank") == 1)
        .select(
            "meter_id",
            (F.col("expected_annual_kwh") / MTUS_PER_YEAR).alias("_meter_mean_kwh"),
        )
    )


def checked_readings(readings: DataFrame, meters: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    """The newest delivery per meter and MTU, with ``_meter_mean_kwh`` and ``_rejections``."""
    enriched = latest_deliveries(readings).join(meter_means(meters), "meter_id", "left")
    return with_rejections(enriched, rules)
