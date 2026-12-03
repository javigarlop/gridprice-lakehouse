"""Refresh the PII vault (``pii.customer_vault``) from Bronze customers, with MERGE.

Runs after ``bronze_customers`` in the ingest job. ``MERGE`` adds new customers and updates a
customer whose PII changed in a newer snapshot; it never deletes. Erasure is the erasure job's
work: it deletes the row and lists the customer in ``pii.erased_customers``, which this task
skips (see ``gridprice.pii.vault``). An unchanged customer isn't rewritten, so a daily run
doesn't add a copy of every person's data to the table's history.

Run locally against dev with Databricks Connect:
    DATABRICKS_CONFIG_PROFILE=gridprice DATABRICKS_SERVERLESS_COMPUTE_ID=auto \
        uv run python src/gridprice/jobs/pii_vault.py --catalog gridprice_dev
"""

import argparse
import re
import sys
from pathlib import Path

from databricks.connect import DatabricksSession
from pyspark.sql import SparkSession

# A spark_python_task gets only this file's folder on sys.path. The bundle syncs src/ to the
# workspace, so add it, as the pipeline's root_path does; a wheel would also install the
# package's dependencies (entsoe-py, Faker, pandera), which this task doesn't need.
# Serverless runs the file with exec(compile(...)), which defines no __file__ (NameError, found
# on dev 2026-12-03); the script's path is then sys.argv[0], as for `python <file>`.
_script = globals().get("__file__") or sys.argv[0]
sys.path.insert(0, str(Path(_script).resolve().parents[2]))

from gridprice.pii.vault import KEY, PII, VAULT_COLUMNS, vault_rows  # noqa: E402

SOURCE_VIEW = "_vault_source"


def merge_statement(catalog: str) -> str:
    """The MERGE from ``SOURCE_VIEW`` into the vault."""
    key = " AND ".join(f"t.{c} = s.{c}" for c in KEY)
    # <=> is NULL-safe: a NULL that stays NULL is no change.
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in (*PII, "country_code"))
    columns = ", ".join(VAULT_COLUMNS)
    values = ", ".join(f"s.{c}" for c in VAULT_COLUMNS)
    updates = ", ".join(f"{c} = s.{c}" for c in VAULT_COLUMNS if c not in KEY)
    return f"""
        MERGE INTO {catalog}.pii.customer_vault AS t
        USING {SOURCE_VIEW} AS s
        ON {key}
        WHEN MATCHED AND s.snapshot_date > t.snapshot_date AND ({changed})
            THEN UPDATE SET {updates}, _updated_at = current_timestamp()
        WHEN NOT MATCHED
            THEN INSERT ({columns}, _updated_at) VALUES ({values}, current_timestamp())
    """  # noqa: S608 - catalog is checked by refresh_vault; columns are constants


def refresh_vault(spark: SparkSession, catalog: str) -> None:
    # The catalog name goes into SQL text, so only accept plain identifiers.
    if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
        raise ValueError(f"not a plain catalog name: {catalog!r}")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.pii.erased_customers (
            customer_id STRING NOT NULL,
            requested_at TIMESTAMP,
            erased_at TIMESTAMP
        )
        COMMENT 'Customers erased under GDPR; the vault never reloads them from Bronze'
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.pii.customer_vault (
            customer_id STRING NOT NULL,
            first_name STRING,
            last_name STRING,
            email STRING,
            phone_number STRING,
            date_of_birth DATE,
            street_address STRING,
            postcode STRING,
            city STRING,
            iban STRING,
            country_code STRING,
            snapshot_date DATE COMMENT 'Snapshot the current values come from',
            _source_file STRING,
            _updated_at TIMESTAMP COMMENT 'When this row was last inserted or changed'
        )
        COMMENT 'Each customer''s newest PII, one row per customer; the only PII outside Bronze'
    """)

    source = vault_rows(
        spark.table(f"{catalog}.bronze.customers"),
        spark.table(f"{catalog}.pii.erased_customers"),
    )
    source.createOrReplaceTempView(SOURCE_VIEW)
    # One row: num_affected_rows, num_updated_rows, num_deleted_rows, num_inserted_rows.
    spark.sql(merge_statement(catalog)).show(truncate=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    args = parser.parse_args()
    refresh_vault(_spark(), args.catalog)


def _spark() -> SparkSession:
    # In a job, this returns the task's session; locally, Databricks Connect builds a remote one.
    return DatabricksSession.builder.getOrCreate()


if __name__ == "__main__":
    main()
