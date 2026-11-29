"""Fixed facts of the synthetic retailer: countries, tariff plans, and the day it starts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

# The population exists from this day on; readings, tariffs and changes start here.
EPOCH = date(2026, 9, 1)
MTU_MINUTES = 15


@dataclass(frozen=True)
class Country:
    code: str
    bidding_zone: str
    locale: str
    share: float
    # Illustrative values, not market data: a typical household's yearly use and tariff prices.
    annual_kwh: float
    fixed_eur_kwh: float
    markup_eur_kwh: float
    standing_eur_month: float


COUNTRIES = (
    Country("ES", "ES", "es_ES", 0.4, 3300, 0.150, 0.020, 4.5),
    Country("NL", "NL", "nl_NL", 0.3, 2500, 0.140, 0.025, 6.0),
    Country("DE", "DE_LU", "de_DE", 0.3, 3200, 0.180, 0.030, 9.0),
)
BY_CODE = {country.code: country for country in COUNTRIES}


@dataclass(frozen=True)
class Plan:
    suffix: str
    name: str
    tariff_type: str
    # Fixed plans: added to the country's fixed price. Dynamic plans pay the day-ahead price.
    premium_eur_kwh: float
    # Share of new customers on this plan.
    weight: float


PLANS = (
    Plan("FIXED", "Fixed", "FIXED", 0.0, 0.5),
    Plan("GREEN", "Fixed Green", "FIXED", 0.012, 0.2),
    Plan("DYNAMIC", "Dynamic", "DYNAMIC", 0.0, 0.3),
)


def tariff_id(country: Country, plan: Plan) -> str:
    return f"{country.code}-{plan.suffix}"


def meter_id(country_code: str, customer_number: int, moves: int) -> str:
    """A meter belongs to a premises: a customer who moves gets a new one."""
    return f"{country_code}-{customer_number:06d}-{moves}"
