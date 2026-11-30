"""Bronze customers: every landed snapshot row, loaded with COPY INTO.

The other Bronze tables use Auto Loader inside the Lakeflow pipeline. Customers use COPY INTO
instead, so both Databricks ingestion methods are in the project. COPY INTO is a SQL command,
not a dataset definition, so it can't live in the declarative pipeline: it runs as its own task
in the ingest job.

COPY INTO records the files it has loaded in the target table's metadata and skips them on
later runs, so a rerun loads nothing twice. Each ``<landing>/customers/<date>.parquet`` is a
full snapshot (``snapshot_date``); Silver keeps the latest state per customer. Overwritten
files are skipped too, unless ``COPY_OPTIONS ('force' = 'true')`` is set.

Run locally against dev with Databricks Connect:
    DATABRICKS_CONFIG_PROFILE=gridprice DATABRICKS_SERVERLESS_COMPUTE_ID=auto \
        uv run python src/gridprice/jobs/bronze_customers.py --catalog gridprice_dev
"""

import argparse
import re

from databricks.connect import DatabricksSession
from pyspark.sql import SparkSession


def copy_customers(spark: SparkSession, catalog: str) -> None:
    # The catalog name goes into SQL text (COPY INTO's source path must be a literal), so
    # only accept plain identifiers.
    if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
        raise ValueError(f"not a plain catalog name: {catalog!r}")
    table = f"{catalog}.bronze.customers"

    # COPY INTO needs an existing table. With no columns, mergeSchema below takes the schema
    # from the first files it loads.
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table}
        COMMENT 'Synthetic customer snapshots with PII, one row per customer per delivery day'
        TBLPROPERTIES ('quality' = 'bronze')
    """)
    result = spark.sql(f"""
        COPY INTO {table}
        FROM (
            SELECT
                *,
                _metadata.file_path AS _source_file,
                _metadata.file_modification_time AS _source_modified_at,
                current_timestamp() AS _ingested_at
            FROM '/Volumes/{catalog}/landing/raw/customers/'
        )
        FILEFORMAT = PARQUET
        PATTERN = '*.parquet'
        COPY_OPTIONS ('mergeSchema' = 'true')
    """)  # noqa: S608 - catalog is checked above
    # One row: num_affected_rows, num_inserted_rows, num_skipped_corrupt_files.
    result.show(truncate=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    args = parser.parse_args()
    copy_customers(_spark(), args.catalog)


def _spark() -> SparkSession:
    # In a job, this returns the task's session; locally, Databricks Connect builds a remote one
    # from the environment (profile, serverless).
    return DatabricksSession.builder.getOrCreate()


if __name__ == "__main__":
    main()
