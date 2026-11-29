"""Twin assets. For now one smoke asset: Dagster, Spark, Delta and UC OSS working together."""

import dagster as dg
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from twin_uc import CATALOG, ensure_schema

SCHEMA, TABLE = "smoke", "dagster_heartbeat"
NAME = f"{CATALOG}.{SCHEMA}.{TABLE}"
LOCATION = f"file:///twin/warehouse/{CATALOG}/{SCHEMA}/{TABLE}"


@dg.asset(group_name="twin_smoke", kinds={"spark", "delta"})
def twin_heartbeat(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Append one row per run to a Delta table registered in Unity Catalog OSS.

    The table keeps every run, so its row count and Delta version grow with each
    materialization; both show as metadata in the Dagster UI.
    """
    ensure_schema(SCHEMA, "Twin smoke tests")
    spark = SparkSession.builder.appName("dagster-heartbeat").getOrCreate()
    try:
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {NAME} (run_id STRING, materialized_at TIMESTAMP) "
            f"USING DELTA LOCATION '{LOCATION}'"
        )
        # A DataFrame write, not spark.sql(..., args=...): with DeltaSparkSessionExtension 4.4.1
        # on Spark 4.2, named parameters never bind, even in a bare SELECT :x
        # (UNBOUND_SQL_PARAMETER; checked 2026-11-29).
        spark.range(1).select(
            F.lit(context.run_id).alias("run_id"),
            F.current_timestamp().alias("materialized_at"),
        ).writeTo(NAME).append()
        rows = spark.table(NAME).count()
        version = spark.sql(f"DESCRIBE HISTORY {NAME}").agg({"version": "max"}).first()
    finally:
        spark.stop()
    context.log.info(f"{NAME}: {rows} rows")
    return dg.MaterializeResult(
        metadata={
            "table": NAME,
            "rows": rows,
            "delta_version": version[0] if version else None,
        }
    )
