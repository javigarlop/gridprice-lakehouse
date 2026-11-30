"""Bronze meters: every landed file row, as delivered.

Each new ``<landing>/meters/<date>.parquet`` is read once (see ``gridprice.platform.landing``).
Each file is a full snapshot (``snapshot_date``); Silver keeps the latest state per meter.
Overwritten files with the same content are skipped, as for tariffs.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.platform.landing import read_landing

spark = SparkSession.builder.getOrCreate()


@dp.table(
    name="meters",
    comment="Synthetic meter snapshots, one row per meter per delivery day",
    table_properties={"quality": "bronze"},
)
def meters() -> DataFrame:
    return read_landing(spark, "meters")
