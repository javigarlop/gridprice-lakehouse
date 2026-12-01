"""Silver customers: an SCD2 history of each customer's contract, from the daily snapshots.

**No PII.** Silver keeps an allowlist of columns (``ATTRIBUTES``), not a denylist, so a new PII
column in Bronze stays out of Silver until someone adds it on purpose. Names, contact details,
date of birth, address and IBAN stay in Bronze until the vault (PLAN.md Phase 4). The allowlist
is applied before the rules, so the quarantine holds no PII either.

A version changes when the customer's tariff, bidding zone, country or contract start changes. A
move changes only PII (and the meter, see ``gridprice.silver.meters``), so it doesn't start one.

``valid_from``:

- **Later versions: ``last_changed_on``** of the version's first snapshot, the day the change
  took effect (the generator applies changes at midnight).
- **First version: ``contract_start_date``.** Changes before a customer's first snapshot can't
  be seen, so the first tariff Silver sees is assumed to have held since the contract started.
  ``last_changed_on`` would be no better: a move after an earlier switch also sets it, which
  would leave a gap with no tariff. Only the first version is affected, and only before the
  first snapshot (2026-10-31 in prod).
"""

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from gridprice.rules import Rule
from gridprice.rules.spark import with_rejections
from gridprice.silver.snapshots import SNAPSHOT, one_row_per_snapshot, versions

KEY = ("customer_id",)
TRACKED = ("country_code", "bidding_zone", "tariff_id", "contract_start_date")
# Every Bronze column Silver may read: no PII (see the module docstring).
ATTRIBUTES = (*KEY, *TRACKED, "last_changed_on", SNAPSHOT, "_source_file", "_ingested_at")
SILVER_COLUMNS = (
    *KEY,
    *TRACKED,
    "valid_from",
    "valid_to",
    "is_current",
    "first_snapshot",
    "last_snapshot",
    "_source_file",
    "_ingested_at",
)


def tariff_countries(tariffs: DataFrame) -> DataFrame:
    """Each tariff ID's country, for the tariff rules (one row per tariff)."""
    return tariffs.groupBy("tariff_id").agg(F.max("country_code").alias("_tariff_country"))


def checked_customers(customers: DataFrame, tariffs: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    """One row per customer and snapshot, without PII, with ``_rejections``."""
    rows = one_row_per_snapshot(customers.select(*ATTRIBUTES), KEY)
    enriched = rows.join(tariff_countries(tariffs), "tariff_id", "left")
    return with_rejections(enriched, rules)


def customer_history(passed: DataFrame) -> DataFrame:
    """SCD2 versions of the snapshot rows that passed the rules."""
    history = versions(
        passed,
        KEY,
        TRACKED,
        valid_from=F.col("last_changed_on"),
        first_valid_from=F.col("contract_start_date"),
    )
    return history.select(*SILVER_COLUMNS)
