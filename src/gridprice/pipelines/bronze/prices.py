"""Bronze ENTSO-E day-ahead prices: every landed file row, as delivered.

Auto Loader picks up each new file under ``<landing>/prices/run=<UTC time>/<zone>/<date>.parquet``
once. A re-fetched day arrives as a new file in a new ``run=`` folder, so Bronze keeps every
delivery and Silver keeps the latest one per MTU (by ``fetched_at_utc``).
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
LANDING = spark.conf.get("gridprice.landing_path")


@dp.table(
    name="prices",
    comment="ENTSO-E day-ahead prices per bidding zone and MTU, one row per landed file row",
    table_properties={"quality": "bronze"},
)
def prices() -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        # run=<UTC time> is the only Hive-style folder; it identifies the fetch.
        .option("cloudFiles.partitionColumns", "run")
        .load(f"{LANDING}/prices/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
