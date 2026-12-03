"""The PII vault: each customer's newest personal data, one row per customer.

Silver and Gold carry ``customer_id`` only (``gridprice.silver.customers`` keeps an allowlist).
The vault is where the ID meets the person: name, contact details, date of birth, address and
IBAN. Masks, tags and grants go on this one table, and an erasure deletes one row here.

It is a normal Delta table, written with ``MERGE`` by a job task (``gridprice.jobs.pii_vault``),
not a pipeline materialized view: an MV is rebuilt from Bronze, so a deleted row would come back
on the next update. For the same reason the source skips every ``customer_id`` in
``pii.erased_customers``, the list the erasure job writes: Bronze can still hold that person's
old snapshots until the erasure has purged them.
"""

from pyspark.sql import DataFrame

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
