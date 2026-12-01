"""Silver prices and their quarantine, as materialized views over Bronze.

Materialized views for the same reason as readings: a re-fetch can restate any past day, so
each update recomputes Silver from Bronze (see ``gridprice.silver.prices`` for the steps).
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.expectations import checked_dataset
from gridprice.rules import load_rules
from gridprice.rules.spark import passed, rejected
from gridprice.silver.prices import checked_prices, to_15_minutes

spark = SparkSession.builder.getOrCreate()
RULES = load_rules("prices")
# mtu_start_local (Silver) and _mtu_start_market (checked, quarantine) are TIMESTAMP_NTZ, which
# needs this Delta table feature. Databricks doesn't add it to an existing table on its own
# (DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT on dev, 2026-12-01); open-source Delta does, so the
# twin never showed it.
TIMESTAMP_NTZ = {"delta.feature.timestampNtz": "supported"}


@checked_dataset(
    spark,
    "prices_checked",
    RULES,
    "Newest fetch per zone and delivery day, every row, with the rules it breaks in _rejections",
    table_properties=TIMESTAMP_NTZ,
)
def prices_checked() -> DataFrame:
    return checked_prices(spark.read.table("bronze.prices"), RULES)


@dp.materialized_view(
    name="silver.prices",
    comment="Day-ahead prices per bidding zone in 15-minute MTUs, UTC and local time, from the "
    "newest fetch of each delivery day that passes every rule",
    table_properties={"quality": "silver", **TIMESTAMP_NTZ},
)
def prices() -> DataFrame:
    return to_15_minutes(spark.read.table("prices_checked").where(passed()))


@dp.materialized_view(
    name="silver.prices_quarantine",
    comment="Price rows that break a rule, as fetched, with the rule names in _rejections "
    "(rules/silver.yml)",
    table_properties={"quality": "quarantine", **TIMESTAMP_NTZ},
)
def prices_quarantine() -> DataFrame:
    return spark.read.table("prices_checked").where(rejected())
