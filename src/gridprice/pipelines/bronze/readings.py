"""Bronze readings: every landed file row, as delivered.

Auto Loader picks up each new ``<landing>/readings/<zone>/<date>.parquet`` once. The zone
folder is not Hive-style (no ``zone=``), so it adds no partition column; ``bidding_zone`` is in
the file. Late, corrected and duplicate rows are kept as delivered: Silver dedupes them by
``delivered_at_utc``.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
LANDING = spark.conf.get("gridprice.landing_path")


@dp.table(
    name="readings",
    comment="Synthetic 15-minute smart-meter readings, one row per landed file row",
    table_properties={"quality": "bronze"},
)
def readings() -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(f"{LANDING}/readings/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
