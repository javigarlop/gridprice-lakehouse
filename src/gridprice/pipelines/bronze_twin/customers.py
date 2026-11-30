"""Bronze customers on the twin: every landed snapshot row, as delivered.

On Databricks, customers load with COPY INTO in their own job task (ADR 0006,
``gridprice.jobs.bronze_customers``). COPY INTO is Databricks-only, so the twin loads them like
the other datasets, with the same lineage columns. This folder is in the twin's pipeline spec
only; the Databricks pipeline includes ``pipelines/bronze/**``.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.landing import read_landing

spark = SparkSession.builder.getOrCreate()


@dp.table(
    name="customers",
    comment="Synthetic customer snapshots with PII, one row per customer per delivery day",
    table_properties={"quality": "bronze"},
)
def customers() -> DataFrame:
    return read_landing(spark, "customers")
