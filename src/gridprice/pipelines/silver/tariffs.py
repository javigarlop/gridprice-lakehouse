"""Silver tariffs (SCD2 history) and their quarantine, as materialized views over Bronze.

Materialized views, as for readings: the history is rebuilt from every Bronze snapshot on each
update (``gridprice.silver.snapshots``), so reruns are idempotent and a late snapshot lands in
the right place.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.expectations import checked_dataset
from gridprice.rules import load_rules
from gridprice.rules.spark import passed, rejected
from gridprice.silver.tariffs import checked_tariffs, tariff_history

spark = SparkSession.builder.getOrCreate()
RULES = load_rules("tariffs")


@checked_dataset(
    spark,
    "tariffs_checked",
    RULES,
    "One row per tariff and snapshot, with the rules it breaks in _rejections",
)
def tariffs_checked() -> DataFrame:
    return checked_tariffs(spark.read.table("bronze.tariffs"), RULES)


@dp.materialized_view(
    name="silver.tariffs",
    comment="Tariff prices as an SCD2 history: one row per version, valid_from to valid_to "
    "(exclusive), from the snapshots that pass every rule",
    table_properties={"quality": "silver"},
)
def tariffs() -> DataFrame:
    return tariff_history(spark.read.table("tariffs_checked").where(passed()))


@dp.materialized_view(
    name="silver.tariffs_quarantine",
    comment="Tariff snapshot rows that break a rule, with the rule names in _rejections "
    "(rules/silver.yml)",
    table_properties={"quality": "quarantine"},
)
def tariffs_quarantine() -> DataFrame:
    return spark.read.table("tariffs_checked").where(rejected())
