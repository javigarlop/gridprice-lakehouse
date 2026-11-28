"""Spike 1: Databricks Connect against Free Edition serverless compute.

Runs only with `make test-databricks`: it needs the `gridprice` CLI profile and
starts a serverless Spark session in the workspace.
"""

import os
from collections.abc import Iterator

import pytest
from databricks.connect import DatabricksSession
from pyspark.sql import SparkSession

pytestmark = pytest.mark.databricks


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    profile = os.environ.get("DATABRICKS_PROFILE", "gridprice")
    session = DatabricksSession.builder.profile(profile).serverless(True).getOrCreate()
    yield session
    session.stop()


def test_runs_a_spark_job_on_serverless(spark: SparkSession) -> None:
    assert spark.range(1_000).selectExpr("sum(id) AS s").first()["s"] == 499_500


def test_reads_unity_catalog_table(spark: SparkSession) -> None:
    rows = spark.sql(
        "SELECT bidding_zone, count(*) AS n FROM gridprice_dev.bronze.prices GROUP BY ALL"
    ).collect()
    assert rows, "gridprice_dev.bronze.prices is empty"
    assert all(r["n"] > 0 for r in rows)
