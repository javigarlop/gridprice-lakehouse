"""Where a customer's data lives in Unity Catalog, and the SQL that finds or deletes it.

Tables written outside the pipeline are deleted from directly (``erase=True``). The pipeline's
Silver and Gold materialized views refuse ``DELETE`` and time travel; they lose the person
when the next pipeline update recomputes them from the cleaned Bronze tables, so they are only
checked (``erase=False``), like the twin's masked dbt tables. Readings carry a meter ID, not a
customer ID, so they are found through the person's meters, including old ones from before a
move.
"""

import re
from collections.abc import Iterable
from dataclasses import dataclass

# customer_id (C000123) and meter_id (ES-000123-0) values go into SQL text: accept only these.
_ID = re.compile(r"[A-Z0-9][A-Z0-9-]{0,63}")


@dataclass(frozen=True)
class Location:
    table: str  # schema.table, within the environment's catalog
    column: str  # customer_id, meter_id, or result_row (text that may hold either)
    erase: bool  # deleted by the erasure job; False: rebuilt from Bronze by the pipeline


LOCATIONS = (
    Location("pii.customer_vault", "customer_id", erase=True),
    Location("bronze.customers", "customer_id", erase=True),
    Location("bronze.meters", "customer_id", erase=True),
    Location("bronze.readings", "meter_id", erase=True),
    Location("marts.monthly_bill", "customer_id", erase=True),
    # Elementary keeps sample rows of failed tests as JSON text.
    Location("marts_elementary.test_result_rows", "result_row", erase=True),
    Location("silver.customers", "customer_id", erase=False),
    Location("silver.customers_quarantine", "customer_id", erase=False),
    Location("silver.meters", "customer_id", erase=False),
    Location("silver.meters_quarantine", "customer_id", erase=False),
    Location("silver.readings", "meter_id", erase=False),
    Location("silver.readings_quarantine", "meter_id", erase=False),
    Location("gold.consumption_cost", "customer_id", erase=False),
    # Twin only (ADR 0004): dbt tables rebuilt from the vault, so only checked. Databricks masks
    # the vault itself and has no such tables; a missing table is skipped.
    Location("marts.customers_masked", "customer_id", erase=False),
    Location("marts.customers_masked_es", "customer_id", erase=False),
    Location("marts.customers_masked_nl", "customer_id", erase=False),
    Location("marts.customers_masked_de", "customer_id", erase=False),
)


def checked_ids(ids: Iterable[str]) -> list[str]:
    """The IDs, sorted and deduplicated, once each one is known to be safe in SQL text."""
    unique = sorted(set(ids))
    for value in unique:
        if not _ID.fullmatch(value):
            raise ValueError(f"not a customer or meter ID: {value!r}")
    return unique


def predicate(location: Location, customers: Iterable[str], meters: Iterable[str]) -> str:
    """The WHERE clause that matches these customers' rows at ``location``.

    Returns ``false`` when there is nothing to match (a customer without meters has no readings).
    """
    customers, meters = checked_ids(customers), checked_ids(meters)
    if location.column == "result_row":
        ids = customers + meters
        return f"result_row RLIKE '{'|'.join(ids)}'" if ids else "false"
    ids = customers if location.column == "customer_id" else meters
    if not ids:
        return "false"
    return f"{location.column} IN ({', '.join(repr(value) for value in ids)})"
