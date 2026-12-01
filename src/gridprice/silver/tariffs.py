"""Silver tariffs: an SCD2 history of every tariff's prices, from the daily snapshots.

Rules run on each snapshot row (``rules/silver.yml``); a rejected row goes to quarantine and is
left out of the history, so a bad snapshot between two good ones doesn't start a version. A
version is valid from its ``price_valid_from``: the generator revises prices on the 1st of a
month, and that date is in the data, so ``valid_from`` is exact.
"""

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from gridprice.rules import Rule
from gridprice.rules.spark import with_rejections
from gridprice.silver.snapshots import one_row_per_snapshot, versions

KEY = ("tariff_id",)
TRACKED = (
    "country_code",
    "tariff_type",
    "tariff_name",
    "energy_price_eur_kwh",
    "markup_eur_kwh",
    "standing_charge_eur_month",
)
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


def checked_tariffs(tariffs: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    """One row per tariff and snapshot, with ``_rejections``."""
    return with_rejections(one_row_per_snapshot(tariffs, KEY), rules)


def tariff_history(passed: DataFrame) -> DataFrame:
    """SCD2 versions of the snapshot rows that passed the rules."""
    history = versions(passed, KEY, TRACKED, valid_from=F.col("price_valid_from"))
    return history.select(*SILVER_COLUMNS)
