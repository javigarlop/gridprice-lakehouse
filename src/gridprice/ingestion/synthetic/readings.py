"""Smart-meter readings: 15-minute consumption per meter, delivered daily with real-world mess.

A delivery on day D carries the readings of D-1, except for the meter-days held back as late.
It also carries:

- late meter-days from up to MAX_DELAY_DAYS earlier;
- corrections: on-time meter-days of D-1-CORRECTION_DELAY_DAYS, restated with other values;
- defects: duplicate rows, negative values, spikes, and meters that don't exist.

Silver keeps the newest ``delivered_at_utc`` per meter and MTU and quarantines the defects.
"""

from __future__ import annotations

from collections import OrderedDict
from datetime import UTC, date, datetime, time, timedelta

import numpy as np
import pandas as pd

from gridprice.ingestion.entsoe import delivery_window
from gridprice.ingestion.synthetic.model import EPOCH, MTU_MINUTES
from gridprice.ingestion.synthetic.population import Population, active_meters
from gridprice.ingestion.synthetic.seeds import rng

LATE_RATE = 0.01  # of meter-days
MAX_DELAY_DAYS = 3
CORRECTION_RATE = 0.002  # of on-time meter-days
CORRECTION_DELAY_DAYS = 2  # after the on-time delivery
DUPLICATE_RATE = 0.005  # of rows
NEGATIVE_RATE = 0.0005  # of rows
SPIKE_RATE = 0.0002  # of rows
SPIKE_FACTOR = 100
UNKNOWN_METER_DAYS = 2  # per delivery
# Lognormal noise on each meter's day and on each MTU (sigma).
DAY_NOISE, MTU_NOISE = 0.15, 0.25
# Deliveries arrive between 04:00 and 06:00 UTC.
DELIVERY_HOUR_UTC, DELIVERY_WINDOW_MINUTES = 4, 120
CACHED_DAYS = 8


def _bump(hours: np.ndarray, centre: float, width: float) -> np.ndarray:
    result: np.ndarray = np.exp(-(((hours - centre) / width) ** 2) / 2)
    return result


def load_shape(hours: np.ndarray, weekend: bool) -> np.ndarray:
    """Relative household load by local hour: a base load, morning and evening peaks."""
    morning = 9.0 if weekend else 7.5
    return (
        0.5
        + 0.8 * _bump(hours, morning, 1.5)
        + 0.3 * _bump(hours, 13.0, 2.0)
        + 1.3 * _bump(hours, 19.5, 2.0)
    )


def seasonal_factor(day: date) -> float:
    """More use in winter: +25% in mid-January, -25% in mid-July."""
    return float(1 + 0.25 * np.cos(2 * np.pi * (day.timetuple().tm_yday - 15) / 365.25))


def _lognormal(
    generator: np.random.Generator, sigma: float, size: int | tuple[int, int]
) -> np.ndarray:
    """Noise with mean 1, so it doesn't bias the expected consumption."""
    result: np.ndarray = generator.lognormal(-(sigma**2) / 2, sigma, size)
    return result


class Readings:
    def __init__(self, population: Population) -> None:
        self.population = population
        self.seed = population.seed
        self._days: OrderedDict[date, pd.DataFrame] = OrderedDict()

    def day(self, reading_day: date) -> pd.DataFrame:
        """The true readings of every active meter on ``reading_day``, before any mess."""
        if reading_day in self._days:
            self._days.move_to_end(reading_day)
            return self._days[reading_day]
        _, meters = self.population.on(reading_day)
        meters = active_meters(meters, reading_day)
        start, end = delivery_window(reading_day)
        local = pd.date_range(start, end, freq=f"{MTU_MINUTES}min", inclusive="left")
        hours = np.asarray(local.hour + local.minute / 60, dtype=float)
        shape = load_shape(hours, reading_day.weekday() >= 5)  # noqa: PLR2004 - Saturday
        # A 23- or 25-hour day uses proportionally less or more energy.
        shape = shape / shape.sum() * len(local) / (24 * 60 / MTU_MINUTES)

        generator = rng(self.seed, "consumption", reading_day)
        daily = (
            meters["expected_annual_kwh"].to_numpy()
            / 365
            * seasonal_factor(reading_day)
            * _lognormal(generator, DAY_NOISE, len(meters))
        )
        values = (
            daily[:, None]
            * shape[None, :]
            * _lognormal(generator, MTU_NOISE, (len(meters), len(local)))
        )
        frame = pd.DataFrame(
            {
                "meter_id": np.repeat(meters["meter_id"].to_numpy(), len(local)),
                "bidding_zone": np.repeat(meters["bidding_zone"].to_numpy(), len(local)),
                "mtu_start_utc": np.tile(local.tz_convert("UTC"), len(meters)),
                "mtu_minutes": MTU_MINUTES,
                "consumption_kwh": values.ravel().round(4),
            }
        )
        self._days[reading_day] = frame
        if len(self._days) > CACHED_DAYS:
            self._days.popitem(last=False)
        return frame

    def delays(self, reading_day: date) -> pd.Series:
        """Days each meter's readings for ``reading_day`` are late: 0 for most meters."""
        meters = self.day(reading_day)["meter_id"].unique()
        generator = rng(self.seed, "late", reading_day)
        late = generator.random(len(meters)) < LATE_RATE
        days = generator.integers(1, MAX_DELAY_DAYS + 1, len(meters))
        return pd.Series(np.where(late, days, 0), index=meters)

    def corrections(self, reading_day: date) -> pd.Series:
        """Restatement factor per corrected meter (only meters delivered on time)."""
        delays = self.delays(reading_day)
        generator = rng(self.seed, "correct", reading_day)
        corrected = (generator.random(len(delays)) < CORRECTION_RATE) & (delays.to_numpy() == 0)
        factors = generator.uniform(0.7, 1.3, len(delays))
        return pd.Series(factors[corrected], index=delays.index[corrected])

    def delivery(self, delivery_day: date) -> pd.DataFrame:
        """Every row of the delivery on ``delivery_day``, all zones, with ``delivered_at_utc``."""
        if delivery_day <= EPOCH:
            raise ValueError(f"the first delivery is on {EPOCH + timedelta(days=1)}")
        parts = []
        for delay in range(MAX_DELAY_DAYS + 1):
            reading_day = delivery_day - timedelta(days=1 + delay)
            if reading_day >= EPOCH:
                frame = self.day(reading_day)
                due = frame["meter_id"].map(self.delays(reading_day)) == delay
                parts.append(frame[due])
        corrected_day = delivery_day - timedelta(days=1 + CORRECTION_DELAY_DAYS)
        if corrected_day >= EPOCH:
            factors = self.corrections(corrected_day)
            frame = self.day(corrected_day)
            frame = frame[frame["meter_id"].isin(factors.index)].copy()
            frame["consumption_kwh"] = (
                frame["consumption_kwh"] * frame["meter_id"].map(factors)
            ).round(4)
            parts.append(frame)
        parts.append(self._unknown_meters(delivery_day))
        return self._defects(delivery_day, pd.concat(parts, ignore_index=True))

    def _unknown_meters(self, delivery_day: date) -> pd.DataFrame:
        """Real-looking readings under meter IDs that no meter snapshot contains."""
        yesterday = self.day(delivery_day - timedelta(days=1))
        generator = rng(self.seed, "unknown", delivery_day)
        meters = yesterday["meter_id"].unique()
        parts = []
        for source in generator.choice(meters, size=UNKNOWN_METER_DAYS, replace=False):
            frame = yesterday[yesterday["meter_id"] == source].copy()
            # Real meter numbers stay below 900000 (one per customer), so 9xxxxx never exists.
            frame["meter_id"] = f"{source[:2]}-9{int(generator.integers(100000)):05d}-0"
            parts.append(frame)
        return pd.concat(parts, ignore_index=True)

    def _defects(self, delivery_day: date, rows: pd.DataFrame) -> pd.DataFrame:
        generator = rng(self.seed, "defects", delivery_day)
        rows = rows.copy()
        negative = generator.random(len(rows)) < NEGATIVE_RATE
        rows.loc[negative, "consumption_kwh"] *= -1
        spike = generator.random(len(rows)) < SPIKE_RATE
        rows.loc[spike, "consumption_kwh"] *= SPIKE_FACTOR
        duplicates = rows[generator.random(len(rows)) < DUPLICATE_RATE]
        rows = pd.concat([rows, duplicates], ignore_index=True)
        delivered = {
            zone: datetime.combine(delivery_day, time(DELIVERY_HOUR_UTC), UTC)
            + timedelta(minutes=int(generator.integers(DELIVERY_WINDOW_MINUTES)))
            for zone in sorted(rows["bidding_zone"].unique())
        }
        rows["delivered_at_utc"] = pd.to_datetime(rows["bidding_zone"].map(delivered), utc=True)
        return rows.sort_values(["bidding_zone", "meter_id", "mtu_start_utc"], ignore_index=True)
