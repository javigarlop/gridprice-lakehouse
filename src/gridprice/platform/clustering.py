"""Liquid Clustering keys for a pipeline dataset: on Databricks only.

On Databricks, ``cluster_by`` on a materialized view creates a Liquid Clustered Delta table.

On the twin, open-source ``spark-pipelines`` 4.2 hands the keys to Delta 4.4.1 as a partition
transform, and Delta refuses the table: ``DELTA_OPERATION_NOT_ALLOWED: Partitioning by
expressions is not supported for Delta tables`` (checked 2026-12-02). Delta itself can cluster
there: ``CREATE TABLE ... CLUSTER BY`` in Spark SQL on the twin, with UC OSS, gives a table with
the ``clustering`` feature and its keys in ``DESCRIBE DETAIL``. Only the pipeline API's path is
missing, so the twin's tables are left unclustered; the data is small enough not to need it.
"""

from collections.abc import Sequence

from pyspark.sql import SparkSession

from gridprice.platform.landing import PLATFORMS


def cluster_by(spark: SparkSession, columns: Sequence[str]) -> list[str] | None:
    """``columns`` on Databricks, ``None`` (no clustering) on the twin."""
    platform = spark.conf.get("gridprice.platform")
    if platform == "databricks":
        return list(columns)
    if platform == "twin":
        return None
    raise ValueError(f"gridprice.platform must be one of {PLATFORMS}, not {platform!r}")
