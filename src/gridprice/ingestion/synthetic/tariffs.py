"""Tariffs: three plans per country, with prices revised on some 1sts of the month."""

from __future__ import annotations

from datetime import date

import pandas as pd

from gridprice.ingestion.synthetic.model import COUNTRIES, EPOCH, PLANS, tariff_id
from gridprice.ingestion.synthetic.seeds import rng

# On each 1st of the month, a tariff's price is revised with this probability.
REVISION_RATE = 0.4
# Revisions drift prices up by about 1% with a 3% spread.
REVISION_MEAN, REVISION_SPREAD = 0.01, 0.03


def _month_index(day: date) -> int:
    return day.year * 12 + day.month - 1


def _price_factor(seed: int, tariff_number: int, day: date) -> tuple[float, date]:
    """How far a tariff's price has moved since EPOCH, and the day the current price started."""
    factor, valid_from = 1.0, EPOCH
    for month in range(_month_index(EPOCH) + 1, _month_index(day) + 1):
        generator = rng(seed, "tariff-revision", tariff_number, month)
        if generator.random() < REVISION_RATE:
            factor *= 1 + generator.normal(REVISION_MEAN, REVISION_SPREAD)
            valid_from = date(month // 12, month % 12 + 1, 1)
    return factor, valid_from


def tariffs_on(seed: int, day: date) -> pd.DataFrame:
    """Every tariff as it stands on ``day``."""
    rows: list[dict[str, object]] = []
    for country in COUNTRIES:
        for plan in PLANS:
            number = len(rows)
            factor, valid_from = _price_factor(seed, number, day)
            fixed = plan.tariff_type == "FIXED"
            rows.append(
                {
                    "tariff_id": tariff_id(country, plan),
                    "country_code": country.code,
                    "tariff_type": plan.tariff_type,
                    "tariff_name": f"{country.code} {plan.name}",
                    "energy_price_eur_kwh": (
                        round((country.fixed_eur_kwh + plan.premium_eur_kwh) * factor, 4)
                        if fixed
                        else None
                    ),
                    "markup_eur_kwh": None if fixed else round(country.markup_eur_kwh * factor, 4),
                    "standing_charge_eur_month": country.standing_eur_month,
                    "price_valid_from": valid_from,
                    "snapshot_date": day,
                }
            )
    return pd.DataFrame(rows)
