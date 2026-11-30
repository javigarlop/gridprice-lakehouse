"""Bronze tariffs: every landed file row, as delivered.

Auto Loader picks up each new ``<landing>/tariffs/<date>.parquet`` once. Each file is a full
snapshot, so Bronze holds one copy of every tariff per delivery day; Silver builds the SCD2
history from them. A regenerated day overwrites the same file with the same content, and Auto
Loader skips overwritten files (``cloudFiles.allowOverwrites`` is false by default).
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
LANDING = spark.conf.get("gridprice.landing_path")


@dp.table(
    name="tariffs",
    comment="Synthetic tariff snapshots, one row per tariff per delivery day",
    table_properties={"quality": "bronze"},
)
def tariffs() -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(f"{LANDING}/tariffs/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
