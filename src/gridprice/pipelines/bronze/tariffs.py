"""Bronze tariffs: every landed file row, as delivered.

Each new ``<landing>/tariffs/<date>.parquet`` is read once (see ``gridprice.platform.landing``).
Each file is a full snapshot, so Bronze holds one copy of every tariff per delivery day; Silver
builds the SCD2 history from them. A regenerated day overwrites the same file with the same
content, and both readers skip a file path they have already read.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.landing import read_landing

spark = SparkSession.builder.getOrCreate()


@dp.table(
    name="tariffs",
    comment="Synthetic tariff snapshots, one row per tariff per delivery day",
    table_properties={"quality": "bronze"},
)
def tariffs() -> DataFrame:
    return read_landing(spark, "tariffs")
