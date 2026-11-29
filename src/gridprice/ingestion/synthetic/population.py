"""Customers and meters: a population created at EPOCH, then a few moves and switches a day."""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import pandas as pd
from faker import Faker

from gridprice.ingestion.synthetic.model import (
    BY_CODE,
    COUNTRIES,
    EPOCH,
    PLANS,
    Country,
    meter_id,
    tariff_id,
)
from gridprice.ingestion.synthetic.seeds import faker_seed, rng

# Per customer per day.
MOVE_RATE = 0.0005
SWITCH_RATE = 0.001
# Spread of yearly consumption around the country's typical household (lognormal sigma).
ANNUAL_KWH_SPREAD = 0.35
FIRST_CONTRACT = date(2018, 1, 1)
OLDEST_BIRTH, YOUNGEST_BIRTH = date(1936, 1, 1), date(2006, 1, 1)


def _address(fake: Faker) -> dict[str, str]:
    return {
        "street_address": fake.street_address(),
        "postcode": fake.postcode(),
        "city": fake.city(),
    }


def _person(fake: Faker) -> dict[str, object]:
    return {
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.free_email(),
        "phone_number": fake.phone_number(),
        # Between fixed dates: Faker's date_of_birth() depends on today's date.
        "date_of_birth": fake.date_between_dates(OLDEST_BIRTH, YOUNGEST_BIRTH),
        **_address(fake),
        "iban": fake.iban(),
    }


def _sizes(size: int) -> list[int]:
    """Customers per country; the last country takes the rounding remainder."""
    sizes = [round(size * country.share) for country in COUNTRIES[:-1]]
    return [*sizes, size - sum(sizes)]


def _annual_kwh(generator: np.random.Generator, country: Country, count: int) -> np.ndarray:
    return np.round(country.annual_kwh * generator.lognormal(0, ANNUAL_KWH_SPREAD, count))


class Population:
    """The customers and meters on any day from EPOCH on, computed once per day and kept."""

    def __init__(self, seed: int, size: int) -> None:
        self.seed = seed
        self.size = size
        self._states: dict[date, tuple[pd.DataFrame, pd.DataFrame]] = {EPOCH: self._initial()}

    def on(self, day: date) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Customers and meters as they stand on ``day`` (changes take effect at midnight)."""
        if day < EPOCH:
            raise ValueError(f"the synthetic population starts on {EPOCH}, not {day}")
        known = max(d for d in self._states if d <= day)
        customers, meters = self._states[known]
        while known < day:
            known += timedelta(days=1)
            customers, meters = self._changes(known, customers, meters)
            self._states[known] = (customers, meters)
        return customers, meters

    def _initial(self) -> tuple[pd.DataFrame, pd.DataFrame]:
        customers, meters = [], []
        number = 0
        for index, (country, count) in enumerate(zip(COUNTRIES, _sizes(self.size), strict=True)):
            generator = rng(self.seed, "customers", index)
            fake = Faker(country.locale)
            fake.seed_instance(faker_seed(generator))
            plans = generator.choice(len(PLANS), size=count, p=[plan.weight for plan in PLANS])
            annual = _annual_kwh(generator, country, count)
            for plan, kwh in zip(plans, annual, strict=True):
                number += 1
                start = fake.date_between_dates(FIRST_CONTRACT, EPOCH - timedelta(days=1))
                customer = f"C{number:06d}"
                customers.append(
                    {
                        "customer_id": customer,
                        **_person(fake),
                        "country_code": country.code,
                        "bidding_zone": country.bidding_zone,
                        "tariff_id": tariff_id(country, PLANS[plan]),
                        "contract_start_date": start,
                        "last_changed_on": start,
                    }
                )
                meters.append(
                    {
                        "meter_id": meter_id(country.code, number, 0),
                        "customer_id": customer,
                        "bidding_zone": country.bidding_zone,
                        "expected_annual_kwh": float(kwh),
                        "installed_on": start,
                        "removed_on": None,
                    }
                )
        return pd.DataFrame(customers), pd.DataFrame(meters)

    def _changes(
        self, day: date, customers: pd.DataFrame, meters: pd.DataFrame
    ) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Moves (new address and meter) and tariff switches that take effect on ``day``."""
        generator = rng(self.seed, "changes", day)
        movers = np.flatnonzero(generator.random(len(customers)) < MOVE_RATE)
        switchers = np.flatnonzero(generator.random(len(customers)) < SWITCH_RATE)
        if movers.size == 0 and switchers.size == 0:
            return customers, meters
        customers, meters = customers.copy(), meters.copy()
        new_meters = []
        for row in movers:
            customer = customers.at[row, "customer_id"]
            country = BY_CODE[customers.at[row, "country_code"]]
            fake = Faker(country.locale)
            fake.seed_instance(faker_seed(rng(self.seed, "move", day, int(row))))
            for column, value in _address(fake).items():
                customers.at[row, column] = value
            customers.at[row, "last_changed_on"] = day
            own = meters["customer_id"] == customer
            meters.loc[own & meters["removed_on"].isna(), "removed_on"] = day
            new_meters.append(
                {
                    "meter_id": meter_id(country.code, int(customer[1:]), int(own.sum())),
                    "customer_id": customer,
                    "bidding_zone": country.bidding_zone,
                    "expected_annual_kwh": float(_annual_kwh(generator, country, 1)[0]),
                    "installed_on": day,
                    "removed_on": None,
                }
            )
        for row in switchers:
            country = BY_CODE[customers.at[row, "country_code"]]
            current = customers.at[row, "tariff_id"]
            others = [tariff_id(country, p) for p in PLANS if tariff_id(country, p) != current]
            customers.at[row, "tariff_id"] = others[int(generator.integers(len(others)))]
            customers.at[row, "last_changed_on"] = day
        if new_meters:
            meters = pd.concat([meters, pd.DataFrame(new_meters)], ignore_index=True)
        return customers, meters


def active_meters(meters: pd.DataFrame, day: date) -> pd.DataFrame:
    """Meters that record readings on ``day``: installed by then and not yet removed."""
    # date.max stands in for "not removed": comparing None with a date would raise.
    removed = meters["removed_on"].where(meters["removed_on"].notna(), date.max)
    active = (meters["installed_on"] <= day) & (removed > day)
    return meters[active]
