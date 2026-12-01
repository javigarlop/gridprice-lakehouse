"""Silver meters (latest state per meter) and their quarantine, as materialized views."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.expectations import checked_dataset
from gridprice.rules import load_rules
from gridprice.rules.spark import passed, rejected
from gridprice.silver.meters import SILVER_COLUMNS, checked_meters

spark = SparkSession.builder.getOrCreate()
RULES = load_rules("meters")


@checked_dataset(
    spark,
    "meters_checked",
    RULES,
    "Each meter's latest snapshot row, with the rules it breaks in _rejections",
)
def meters_checked() -> DataFrame:
    return checked_meters(
        spark.read.table("bronze.meters"), spark.read.table("bronze.customers"), RULES
    )


@dp.materialized_view(
    name="silver.meters",
    comment="Meters as of their latest snapshot; installed_on to removed_on (exclusive, NULL "
    "while installed) is the meter's lifetime",
    table_properties={"quality": "silver"},
)
def meters() -> DataFrame:
    return spark.read.table("meters_checked").where(passed()).select(*SILVER_COLUMNS)


@dp.materialized_view(
    name="silver.meters_quarantine",
    comment="Meters whose latest snapshot row breaks a rule, with the rule names in "
    "_rejections (rules/silver.yml)",
    table_properties={"quality": "quarantine"},
)
def meters_quarantine() -> DataFrame:
    return spark.read.table("meters_checked").where(rejected())
