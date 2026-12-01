"""Silver customers (SCD2 history, no PII) and their quarantine, as materialized views.

On Databricks, ``bronze.customers`` isn't a pipeline dataset: COPY INTO loads it in the job task
before the pipeline (ADR 0006, ``resources/ingest.job.yml``). On the twin it is one.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.expectations import checked_dataset
from gridprice.rules import load_rules
from gridprice.rules.spark import passed, rejected
from gridprice.silver.customers import checked_customers, customer_history

spark = SparkSession.builder.getOrCreate()
RULES = load_rules("customers")


@checked_dataset(
    spark,
    "customers_checked",
    RULES,
    "One row per customer and snapshot, without PII, with the rules it breaks in _rejections",
)
def customers_checked() -> DataFrame:
    return checked_customers(
        spark.read.table("bronze.customers"), spark.read.table("bronze.tariffs"), RULES
    )


@dp.materialized_view(
    name="silver.customers",
    comment="Customer contracts (tariff, zone) as an SCD2 history, without PII: one row per "
    "version, valid_from to valid_to (exclusive), from the snapshots that pass every rule",
    table_properties={"quality": "silver"},
)
def customers() -> DataFrame:
    return customer_history(spark.read.table("customers_checked").where(passed()))


@dp.materialized_view(
    name="silver.customers_quarantine",
    comment="Customer snapshot rows that break a rule, without PII, with the rule names in "
    "_rejections (rules/silver.yml)",
    table_properties={"quality": "quarantine"},
)
def customers_quarantine() -> DataFrame:
    return spark.read.table("customers_checked").where(rejected())
