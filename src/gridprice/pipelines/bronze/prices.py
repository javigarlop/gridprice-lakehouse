"""Bronze ENTSO-E day-ahead prices: every landed file row, as delivered.

Each new file under ``<landing>/prices/run=<UTC time>/<zone>/<date>.parquet`` is read once
(see ``gridprice.platform.landing``). A re-fetched day arrives as a new file in a new ``run=``
folder, so Bronze keeps every delivery and Silver keeps the latest one per MTU (by
``fetched_at_utc``).
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.landing import read_landing

spark = SparkSession.builder.getOrCreate()


@dp.table(
    name="prices",
    comment="ENTSO-E day-ahead prices per bidding zone and MTU, one row per landed file row",
    table_properties={"quality": "bronze"},
)
def prices() -> DataFrame:
    # run=<UTC time> is the only Hive-style folder; it identifies the fetch.
    return read_landing(spark, "prices", partition_columns=["run"])
