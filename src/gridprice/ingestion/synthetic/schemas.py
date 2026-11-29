"""What the generator promises to deliver: the file format (pyarrow) and its checks (Pandera).

Pandera checks the shape of each file before it's written: columns, types, keys, PII present
and well-formed. It deliberately doesn't check that consumption values are plausible: the
negative values, spikes and unknown meters are injected on purpose, and rejecting them is
Silver's job (the rules YAML, Phase 2).
"""

from __future__ import annotations

import pandas as pd
import pandera.pandas as pa
import pyarrow

from gridprice.ingestion.synthetic.model import COUNTRIES, MTU_MINUTES, PLANS

COUNTRY_CODES = [country.code for country in COUNTRIES]
ZONES = [country.bidding_zone for country in COUNTRIES]
DATE = pyarrow.date32()
UTC_TIMESTAMP = pyarrow.timestamp("us", tz="UTC")


def _fields(*fields: tuple[str, pyarrow.DataType]) -> pyarrow.Schema:
    return pyarrow.schema([pyarrow.field(name, kind) for name, kind in fields])


TARIFFS = _fields(
    ("tariff_id", pyarrow.string()),
    ("country_code", pyarrow.string()),
    ("tariff_type", pyarrow.string()),
    ("tariff_name", pyarrow.string()),
    ("energy_price_eur_kwh", pyarrow.float64()),
    ("markup_eur_kwh", pyarrow.float64()),
    ("standing_charge_eur_month", pyarrow.float64()),
    ("price_valid_from", DATE),
    ("snapshot_date", DATE),
)
CUSTOMERS = _fields(
    ("customer_id", pyarrow.string()),
    ("first_name", pyarrow.string()),
    ("last_name", pyarrow.string()),
    ("email", pyarrow.string()),
    ("phone_number", pyarrow.string()),
    ("date_of_birth", DATE),
    ("street_address", pyarrow.string()),
    ("postcode", pyarrow.string()),
    ("city", pyarrow.string()),
    ("iban", pyarrow.string()),
    ("country_code", pyarrow.string()),
    ("bidding_zone", pyarrow.string()),
    ("tariff_id", pyarrow.string()),
    ("contract_start_date", DATE),
    ("last_changed_on", DATE),
    ("snapshot_date", DATE),
)
METERS = _fields(
    ("meter_id", pyarrow.string()),
    ("customer_id", pyarrow.string()),
    ("bidding_zone", pyarrow.string()),
    ("expected_annual_kwh", pyarrow.float64()),
    ("installed_on", DATE),
    ("removed_on", DATE),
    ("snapshot_date", DATE),
)
READINGS = _fields(
    ("meter_id", pyarrow.string()),
    ("bidding_zone", pyarrow.string()),
    ("mtu_start_utc", UTC_TIMESTAMP),
    ("mtu_minutes", pyarrow.int64()),
    ("consumption_kwh", pyarrow.float64()),
    ("delivered_at_utc", UTC_TIMESTAMP),
)


def _text(**kwargs: object) -> pa.Column:
    return pa.Column(str, pa.Check.str_length(min_value=1), **kwargs)  # type: ignore[arg-type]


def _price_matches_type(frame: pd.DataFrame) -> pd.Series:
    """Fixed tariffs have an energy price and no markup; dynamic ones the other way round."""
    fixed = frame["tariff_type"] == "FIXED"
    has_price = frame["energy_price_eur_kwh"].notna()
    has_markup = frame["markup_eur_kwh"].notna()
    result: pd.Series = (fixed == has_price) & (fixed != has_markup)
    return result


def _iban_matches_country(frame: pd.DataFrame) -> pd.Series:
    result: pd.Series = frame["iban"].str[:2] == frame["country_code"]
    return result


def _delivered_after_mtu(frame: pd.DataFrame) -> pd.Series:
    end = frame["mtu_start_utc"] + pd.to_timedelta(frame["mtu_minutes"], unit="min")
    result: pd.Series = frame["delivered_at_utc"] >= end
    return result


TARIFFS_CHECK = pa.DataFrameSchema(
    {
        "tariff_id": _text(unique=True),
        "country_code": pa.Column(str, pa.Check.isin(COUNTRY_CODES)),
        "tariff_type": pa.Column(str, pa.Check.isin(sorted({p.tariff_type for p in PLANS}))),
        "tariff_name": _text(),
        "energy_price_eur_kwh": pa.Column(float, pa.Check.gt(0), nullable=True),
        "markup_eur_kwh": pa.Column(float, pa.Check.ge(0), nullable=True),
        "standing_charge_eur_month": pa.Column(float, pa.Check.ge(0)),
    },
    checks=pa.Check(_price_matches_type, error="price or markup doesn't match tariff_type"),
    strict=False,
)
CUSTOMERS_CHECK = pa.DataFrameSchema(
    {
        "customer_id": _text(unique=True),
        "first_name": _text(),
        "last_name": _text(),
        "email": pa.Column(str, pa.Check.str_contains("@")),
        "phone_number": _text(),
        "street_address": _text(),
        "postcode": _text(),
        "city": _text(),
        "iban": pa.Column(str, pa.Check.str_matches(r"^[A-Z]{2}\d{2}[A-Z0-9]{10,30}$")),
        "country_code": pa.Column(str, pa.Check.isin(COUNTRY_CODES)),
        "bidding_zone": pa.Column(str, pa.Check.isin(ZONES)),
        "tariff_id": _text(),
    },
    checks=pa.Check(_iban_matches_country, error="IBAN country differs from country_code"),
    strict=False,
)
METERS_CHECK = pa.DataFrameSchema(
    {
        "meter_id": _text(unique=True),
        "customer_id": _text(),
        "bidding_zone": pa.Column(str, pa.Check.isin(ZONES)),
        "expected_annual_kwh": pa.Column(float, pa.Check.gt(0)),
    },
    strict=False,
)
READINGS_CHECK = pa.DataFrameSchema(
    {
        "meter_id": _text(),
        "bidding_zone": pa.Column(str, pa.Check.isin(ZONES)),
        "mtu_start_utc": pa.Column(
            pd.DatetimeTZDtype(tz="UTC"),
            pa.Check(lambda ts: ts.dt.minute % MTU_MINUTES == 0, error="not on a 15-minute MTU"),
        ),
        "mtu_minutes": pa.Column(int, pa.Check.eq(MTU_MINUTES)),
        # No range check: negative values and spikes are injected on purpose (see above).
        "consumption_kwh": pa.Column(float),
        "delivered_at_utc": pa.Column(pd.DatetimeTZDtype(tz="UTC")),
    },
    checks=pa.Check(_delivered_after_mtu, error="delivered before the MTU ended"),
    strict=True,
)
