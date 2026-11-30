"""Bronze meters: every landed file row, as delivered.

Auto Loader picks up each new ``<landing>/meters/<date>.parquet`` once. Each file is a full
snapshot (``snapshot_date``); Silver keeps the latest state per meter. Overwritten files with
the same content are skipped, as for tariffs.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
LANDING = spark.conf.get("gridprice.landing_path")


@dp.table(
    name="meters",
    comment="Synthetic meter snapshots, one row per meter per delivery day",
    table_properties={"quality": "bronze"},
)
def meters() -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(f"{LANDING}/meters/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
