"""The PII vault on the twin: the Dagster counterpart of the ``pii_vault`` task on Databricks.

Both run ``gridprice.pii.vault.refresh_vault``: a MERGE of each customer's newest Bronze snapshot
into ``pii.customer_vault``, skipping ``pii.erased_customers``. The asset is in ``pipeline_job``
and depends on ``bronze/customers``, so it runs after the pipeline, as the Databricks task runs
after ``bronze_customers``. A MERGE works on UC OSS managed tables (checked 2026-12-04), which
is why the vault is a normal Delta table on both targets.

The vault holds PII in clear text. On the twin, the analyst gets masked tables built from it,
never the vault itself (ADR 0004); UC OSS has no column masks.
"""

from pathlib import Path

import dagster as dg
from pyspark.sql import SparkSession
from twin_uc import CATALOG, ensure_schema

from gridprice.erasure.twin import ensure_tables
from gridprice.pii.vault import refresh_vault

VAULT = dg.AssetKey(["pii", "customer_vault"])
ERASURE_SQL = Path("/opt/gridprice/governance/databricks/erasure.sql")


@dg.asset(
    key=VAULT,
    deps=[dg.AssetKey(["bronze", "customers"])],
    kinds={"spark", "delta"},
    group_name="pii",
    tags={"contains_pii": "true"},
)
def customer_vault(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """MERGE each customer's newest PII from Bronze into ``pii.customer_vault``."""
    ensure_schema("pii", "PII vault and erasure tables; clear-text PII, never granted to analysts")
    spark = SparkSession.builder.appName("pii-vault").getOrCreate()
    try:
        counts = refresh_vault(spark, CATALOG)
        # The erasure request queue and audit log, as the governance task creates them on every
        # Databricks ingest run: they must exist before the grants (governance/twin_grants).
        ensure_tables(spark, CATALOG, ERASURE_SQL)
        rows = spark.table(f"{CATALOG}.pii.customer_vault").count()
    finally:
        spark.stop()
    context.log.info(f"MERGE: {counts}")
    return dg.MaterializeResult(
        metadata={
            "table": f"{CATALOG}.pii.customer_vault",
            "rows": rows,
            "inserted": counts.get("num_inserted_rows", 0),
            "updated": counts.get("num_updated_rows", 0),
        }
    )
