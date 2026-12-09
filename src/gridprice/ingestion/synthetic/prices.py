"""Synthetic day-ahead prices, for runs without an ENTSO-E token (the twin in CI, ADR 0019).

``SyntheticPriceClient`` answers like ``entsoe-py``'s client, so the prices go through the same
``gridprice.ingestion.entsoe.run``: the same checks (``to_frame``) and the same landing files.
Run with ``python -m gridprice.ingestion.entsoe --synthetic``.

The values are illustrative, not market data: 15-minute MTUs with a daily shape (night trough,
midday solar dip, evening peak), a level per zone and seeded noise. Each zone and day is seeded
on its own, so a day's prices are the same whenever they're generated.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from gridprice.ingestion.synthetic.seeds import rng

SEED = 20261209
# EUR/MWh around which each zone's prices move.
LEVELS = {"ES": 70.0, "NL": 95.0, "DE_LU": 100.0}


def _shape(hours: np.ndarray) -> np.ndarray:
    """Relative price by local hour: evening peak around 19:00, solar dip around 14:00."""
    evening = 0.35 * np.exp(-(((hours - 19.5) / 2.5) ** 2))
    morning = 0.15 * np.exp(-(((hours - 8.5) / 2.0) ** 2))
    solar = -0.30 * np.exp(-(((hours - 14.0) / 3.0) ** 2))
    night = -0.15 * np.exp(-(((hours - 3.5) / 2.5) ** 2))
    return 1.0 + evening + morning + solar + night


class SyntheticPriceClient:
    """A stand-in for ``EntsoePandasClient.query_day_ahead_prices``."""

    def __init__(self, seed: int = SEED) -> None:
        self.seed = seed

    def query_day_ahead_prices(
        self, country_code: str, start: pd.Timestamp, end: pd.Timestamp
    ) -> pd.Series:
        index = pd.date_range(start, end, freq="15min", inclusive="left")
        local = index.tz_convert(start.tz)
        hours = np.asarray(local.hour + local.minute / 60, dtype="float64")
        noise = rng(self.seed, f"prices-{country_code}", start.date()).normal(0, 0.05, len(index))
        prices = LEVELS[country_code] * (_shape(hours) + noise)
        return pd.Series(np.round(prices, 2), index=index)
