"""Read landed files incrementally, on Databricks or on the open-source twin.

Bronze pipeline code is shared by both targets (PLAN.md §4). The one Databricks-only part of it
is Auto Loader (``cloudFiles``), so it sits here. The pipeline's configuration says where it runs:

- ``gridprice.platform``: ``databricks`` or ``twin``.
- ``gridprice.landing_path``: the folder that holds one subfolder per dataset.

Both readers are streaming sources that remember the files they have read (Auto Loader in its
checkpoint, Spark's file source in its metadata log), so each pipeline update loads only new
files. Every row gets the same lineage columns on both targets.
"""

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PLATFORMS = ("databricks", "twin")


def read_landing(
    spark: SparkSession, dataset: str, *, partition_columns: Sequence[str] = ()
) -> DataFrame:
    """Stream the Parquet files under ``<landing>/<dataset>/``, with source-file lineage columns.

    ``partition_columns`` names Hive-style folders (``run=<value>/``) to turn into string columns.
    """
    platform = spark.conf.get("gridprice.platform")
    path = f"{spark.conf.get('gridprice.landing_path')}/{dataset}/"

    if platform == "databricks":
        reader = spark.readStream.format("cloudFiles").option("cloudFiles.format", "parquet")
        if partition_columns:
            reader = reader.option("cloudFiles.partitionColumns", ",".join(partition_columns))
        files = reader.load(path)
    elif platform == "twin":
        # Spark's file source infers partitions only when every folder is Hive-style, and the
        # zone folders (<zone>/) are not. So read every file below the path, and take the
        # partition values from the file path, as Auto Loader does.
        files = spark.readStream.format("parquet").option("recursiveFileLookup", "true").load(path)
        for column in partition_columns:
            files = files.withColumn(
                column, F.regexp_extract(F.col("_metadata.file_path"), f"/{column}=([^/]+)/", 1)
            )
    else:
        raise ValueError(f"gridprice.platform must be one of {PLATFORMS}, not {platform!r}")

    return files.select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_source_modified_at"),
        F.current_timestamp().alias("_ingested_at"),
    )
