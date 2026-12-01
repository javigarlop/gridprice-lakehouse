"""Silver meters: each meter's latest snapshot row, checked against the rules.

No SCD2 here: a meter belongs to one customer and one premises for life (a customer who moves
gets a new meter), so the only thing that changes is ``removed_on``. The meter's lifetime,
``installed_on`` to ``removed_on`` (exclusive, NULL while installed), is its validity interval,
and the latest snapshot has it.
"""

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from gridprice.rules import Rule
from gridprice.rules.spark import with_rejections
from gridprice.silver.snapshots import SNAPSHOT, latest_snapshot, one_row_per_snapshot

KEY = ("meter_id",)
SILVER_COLUMNS = (
    *KEY,
    "customer_id",
    "bidding_zone",
    "expected_annual_kwh",
    "installed_on",
    "removed_on",
    SNAPSHOT,
    "_source_file",
    "_ingested_at",
)


def known_customers(customers: DataFrame) -> DataFrame:
    """Every customer ID in any snapshot, for the ``customer_known`` rule.

    ``groupBy``, not ``distinct()``: like ``drop()``, open-source ``spark-pipelines`` 4.2 resolves
    a ``distinct()`` while it registers the flow, which fails on a fresh twin (``make test-twin``,
    2026-12-01; see ``gridprice.silver.without``).
    """
    return customers.groupBy("customer_id").agg(F.lit(True).alias("_customer_known"))


def checked_meters(meters: DataFrame, customers: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    """Each meter's latest snapshot row, with ``_rejections``."""
    latest = latest_snapshot(one_row_per_snapshot(meters, KEY), KEY)
    enriched = latest.join(known_customers(customers), "customer_id", "left")
    return with_rejections(enriched, rules)
