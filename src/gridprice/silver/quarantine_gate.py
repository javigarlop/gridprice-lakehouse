"""The quarantine share of the newest readings delivery: the number that gates Gold.

Silver is rebuilt from all of Bronze on every update, so the share over the whole quarantine
table hardly moves when one delivery is bad: a day of broken files is diluted by months of good
ones. The gate looks at the newest delivery day only (by ``delivered_at_utc``, which both the
Silver table and its quarantine carry): the rows that delivery left in Silver and in quarantine.

A normal synthetic delivery quarantines a fraction of a percent: 345 of 193,440 readings (0.18%)
for dev's newest delivery day, 2026-12-03 (measured 2026-12-10). The generator injects negative
values and spikes (``gridprice.ingestion.synthetic.readings``): 104 negative and 49 spikes that
day, plus 192 readings of meters missing from the meters snapshot (``meter_known``).
"""

from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class QuarantineShare:
    delivery_day: date | None
    passed: int
    quarantined: int

    @property
    def pct(self) -> float:
        """Quarantined rows as a percentage of the delivery's rows; 0 when it has none."""
        total = self.passed + self.quarantined
        return round(100 * self.quarantined / total, 4) if total else 0.0


def newest_delivery_share(silver: DataFrame, quarantine: DataFrame) -> QuarantineShare:
    """Passed and quarantined rows of the newest delivery day (UTC) across both tables."""
    rows = silver.select(
        F.to_date("delivered_at_utc").alias("day"), F.lit(0).alias("quarantined")
    ).unionByName(
        quarantine.select(F.to_date("delivered_at_utc").alias("day"), F.lit(1).alias("quarantined"))
    )
    newest = rows.agg(F.max("day")).first()
    day = newest[0] if newest else None
    if day is None:
        return QuarantineShare(None, 0, 0)
    # An aggregate without grouping always returns exactly one row.
    counts = (
        rows.where(F.col("day") == F.lit(day))
        .agg(
            F.count("*").alias("rows"),
            F.coalesce(F.sum("quarantined"), F.lit(0)).alias("quarantined"),
        )
        .collect()[0]
    )
    return QuarantineShare(day, counts["rows"] - counts["quarantined"], counts["quarantined"])
