"""The PII vault: each customer's newest personal data, one row per customer.

Silver and Gold carry ``customer_id`` only (``gridprice.silver.customers`` keeps an allowlist).
The vault is where the ID meets the person: name, contact details, date of birth, address and
IBAN. Masks, tags and grants go on this one table, and an erasure deletes one row here.

It is a normal Delta table, written with ``MERGE`` by ``refresh_vault``, not a pipeline
materialized view: an MV is rebuilt from Bronze, so a deleted row would come back
on the next update. For the same reason the source skips every ``customer_id`` in
``pii.erased_customers``, the list the erasure job writes: Bronze can still hold that person's
old snapshots until the erasure has purged them.

``refresh_vault`` is plain PySpark, so both targets run it: the ``pii_vault`` task of the ingest
job on Databricks (``gridprice.jobs.pii_vault``) and the ``pii/customer_vault`` asset on the twin
(``gridprice_orchestration.pii``). Masks differ by target: column masks on Databricks (ADR 0010),
masked tables on the twin (ADR 0004).
"""

import re

from pyspark.sql import DataFrame, SparkSession

from gridprice.silver.snapshots import SNAPSHOT, latest_snapshot, one_row_per_snapshot

KEY = ("customer_id",)
PII = (
    "first_name",
    "last_name",
    "email",
    "phone_number",
    "date_of_birth",
    "street_address",
    "postcode",
    "city",
    "iban",
)
# country_code stays next to the PII for the row filter (one country per analyst view).
VAULT_COLUMNS = (*KEY, *PII, "country_code", SNAPSHOT, "_source_file")


def vault_rows(customers: DataFrame, erased: DataFrame) -> DataFrame:
    """Each customer's row in their newest snapshot, minus erased customers.

    ``customers`` is ``bronze.customers`` (every snapshot, possibly a day delivered twice);
    ``erased`` has a ``customer_id`` column. A customer missing from the newest snapshot keeps
    their last known row: their bills still need a name.
    """
    newest = latest_snapshot(one_row_per_snapshot(customers, KEY), KEY)
    kept = newest.join(erased.select(*KEY), list(KEY), "left_anti")
    return kept.select(*VAULT_COLUMNS)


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


def refresh_vault(spark: SparkSession, catalog: str) -> dict[str, int]:
    """Create the vault and the erased list if missing, then MERGE Bronze into the vault.

    Returns the MERGE's counts: ``num_affected_rows``, ``num_updated_rows``,
    ``num_deleted_rows`` (always 0) and ``num_inserted_rows``.
    """
    # The catalog name goes into SQL text, so only accept plain identifiers.
    if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
        raise ValueError(f"not a plain catalog name: {catalog!r}")

    # USING DELTA: Databricks defaults to Delta, a plain Spark session on the twin to Parquet,
    # which UC OSS refuses for a managed table ("does not support non-Delta managed table").

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.pii.erased_customers (
            customer_id STRING NOT NULL,
            requested_at TIMESTAMP,
            erased_at TIMESTAMP
        )
        USING DELTA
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
        USING DELTA
        COMMENT 'Each customer''s newest PII, one row per customer; the only PII outside Bronze'
    """)

    source = vault_rows(
        spark.table(f"{catalog}.bronze.customers"),
        spark.table(f"{catalog}.pii.erased_customers"),
    )
    source.createOrReplaceTempView(SOURCE_VIEW)
    counts = spark.sql(merge_statement(catalog)).first()
    return counts.asDict() if counts else {}
