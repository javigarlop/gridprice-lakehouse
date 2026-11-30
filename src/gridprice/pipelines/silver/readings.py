"""Silver readings and their quarantine, as materialized views over Bronze.

Materialized views, not streaming tables: Silver keeps the newest delivery per meter and MTU,
which a late or corrected file can change for any past day, so each update recomputes it from
Bronze. Same Bronze, same Silver: reruns and re-deliveries are idempotent by construction. On
Databricks, serverless can refresh a materialized view incrementally; the twin recomputes it.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.expectations import checked_dataset
from gridprice.rules import load_rules
from gridprice.rules.spark import passed, rejected
from gridprice.silver.readings import SILVER_COLUMNS, checked_readings

spark = SparkSession.builder.getOrCreate()
RULES = load_rules("readings")


@checked_dataset(
    spark,
    "readings_checked",
    RULES,
    "Newest delivery per meter and MTU, every row, with the rules it breaks in _rejections",
)
def readings_checked() -> DataFrame:
    return checked_readings(
        spark.read.table("bronze.readings"), spark.read.table("bronze.meters"), RULES
    )


@dp.materialized_view(
    name="silver.readings",
    comment="15-minute readings: the newest delivery per meter and MTU that passes every rule",
    table_properties={"quality": "silver"},
)
def readings() -> DataFrame:
    return spark.read.table("readings_checked").where(passed()).select(*SILVER_COLUMNS)


@dp.materialized_view(
    name="silver.readings_quarantine",
    comment="Readings that break a rule, with the rule names in _rejections (rules/silver.yml)",
    table_properties={"quality": "quarantine"},
)
def readings_quarantine() -> DataFrame:
    return spark.read.table("readings_checked").where(rejected())
