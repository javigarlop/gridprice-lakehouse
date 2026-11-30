"""Bronze readings: every landed file row, as delivered.

Each new ``<landing>/readings/<zone>/<date>.parquet`` is read once (see
``gridprice.platform.landing``). The zone folder is not Hive-style (no ``zone=``), so it adds no
partition column; ``bidding_zone`` is in the file. Late, corrected and duplicate rows are kept as
delivered: Silver dedupes them by ``delivered_at_utc``.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.landing import read_landing

spark = SparkSession.builder.getOrCreate()


@dp.table(
    name="readings",
    comment="Synthetic 15-minute smart-meter readings, one row per landed file row",
    table_properties={"quality": "bronze"},
)
def readings() -> DataFrame:
    return read_landing(spark, "readings")
