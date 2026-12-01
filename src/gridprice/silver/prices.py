"""Silver prices: the newest fetch per zone and delivery day, checked, then in 15-minute MTUs.

Three steps, in this order:

1. **Newest fetch per zone and day.** A re-fetch (``run=`` folder in Bronze) restates the whole
   day, so the newest ``fetched_at_utc`` replaces every row of that day. Per day, not per MTU: a
   60-minute fetch and a 15-minute one have different MTU starts, and per-MTU dedupe would mix
   them.
2. **Rules** on the rows as fetched (``rules/silver.yml``), including ``day_complete``: the MTUs
   must add up to the delivery day's length, 23, 24 or 25 hours in market time.
3. **15-minute MTUs** for the rows that pass. SDAC moved from 60- to 15-minute MTUs on
   2025-10-01; a 60-minute price becomes four 15-minute rows with the same price (EUR/MWh is a
   rate, not a quantity), so prices join one to one with the 15-minute readings.

Times stay in UTC (``mtu_start_utc``); ``mtu_start_local`` is the bidding zone's wall-clock
time, a ``TIMESTAMP_NTZ``. All time zone conversions use ``convert_timezone`` with an explicit
zone, so the result doesn't depend on the Spark session's time zone.
"""

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from gridprice.rules import Rule
from gridprice.rules.spark import with_rejections
from gridprice.silver import without

# SDAC delivery days run midnight to midnight CET/CEST (as in gridprice.ingestion.entsoe, which
# isn't imported here: it pulls in pandas and the HTTP client).
MARKET_TZ = "Europe/Brussels"
MTU_MINUTES = 15
ZONE_TIMEZONES = {
    "ES": "Europe/Madrid",
    "NL": "Europe/Amsterdam",
    "DE_LU": "Europe/Berlin",
}
SILVER_COLUMNS = (
    "bidding_zone",
    "delivery_date",
    "mtu_start_utc",
    "mtu_start_local",
    "mtu_minutes",
    "price_eur_mwh",
    "source_mtu_minutes",
    "fetched_at_utc",
    "_source_file",
    "_ingested_at",
)


def zone_timezone(zone: Column) -> Column:
    """The bidding zone's IANA time zone, or NULL for a zone not in ``ZONE_TIMEZONES``."""
    pairs = [F.lit(part) for item in ZONE_TIMEZONES.items() for part in item]
    return F.create_map(*pairs)[zone]


def wall_clock(instant: Column, timezone: Column) -> Column:
    """The wall-clock time (``TIMESTAMP_NTZ``) of a ``TIMESTAMP`` in ``timezone``.

    ``convert_timezone`` without a source zone reads the instant in the session time zone and
    converts from there, so the session time zone cancels out.
    """
    return F.convert_timezone(None, timezone, instant)


def latest_fetches(prices: DataFrame) -> DataFrame:
    """Every row of the newest fetch per zone and delivery day.

    Two files with the same fetch time (the same run delivered twice) tie-break on the source
    file path, so the result doesn't depend on the order Spark reads the rows in.
    """
    day = Window.partitionBy("bidding_zone", "delivery_date")
    fetch = F.struct("fetched_at_utc", "_source_file")
    marked = prices.withColumn("_newest", F.max(fetch).over(day))
    return without(marked.where(fetch == F.col("_newest")), "_newest")


def day_minutes(day: Column) -> Column:
    """The length of a delivery day in market time, in minutes: 1380, 1440 or 1500."""
    start = F.convert_timezone(F.lit(MARKET_TZ), F.lit("UTC"), day.cast("timestamp_ntz"))
    end = F.convert_timezone(
        F.lit(MARKET_TZ), F.lit("UTC"), F.date_add(day, 1).cast("timestamp_ntz")
    )
    return F.timestamp_diff("MINUTE", start, end)


def checked_prices(prices: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    """The newest fetch per zone and day, with the helper columns and ``_rejections``."""
    day = Window.partitionBy("bidding_zone", "delivery_date")
    enriched = (
        latest_fetches(prices)
        .withColumn("_zone_timezone", zone_timezone(F.col("bidding_zone")))
        .withColumn("_mtu_start_market", wall_clock(F.col("mtu_start_utc"), F.lit(MARKET_TZ)))
        .withColumn("_day_minutes", F.sum("mtu_minutes").over(day))
        .withColumn("_expected_day_minutes", day_minutes(F.col("delivery_date")))
    )
    return with_rejections(enriched, rules)


def to_15_minutes(prices: DataFrame) -> DataFrame:
    """One row per 15-minute MTU; a 60-minute row becomes four with the same price.

    Expects rows that passed the rules, so ``mtu_minutes`` is 15 or 60 and the zone is known.
    """
    offsets = F.sequence(F.lit(0), F.col("mtu_minutes") - MTU_MINUTES, F.lit(MTU_MINUTES))
    return (
        prices.withColumn("source_mtu_minutes", F.col("mtu_minutes"))
        .withColumn("_offset", F.explode(offsets))
        .withColumn("mtu_start_utc", F.timestamp_add("MINUTE", "_offset", "mtu_start_utc"))
        .withColumn("mtu_minutes", F.lit(MTU_MINUTES).cast("long"))
        .withColumn(
            "mtu_start_local",
            wall_clock(F.col("mtu_start_utc"), zone_timezone(F.col("bidding_zone"))),
        )
        .select(*SILVER_COLUMNS)
    )
